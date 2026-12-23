package treee2etest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The Runner runs this many tasks at once.
const runnerSlots = 16

// Two tree sessions share one Runner, each with a batch over its limit, so a
// completion in one tree starts tasks of the other in the same transition. Fails
// if the commit hook writes a whole transition to one database (byTree).
func TestServeRunsTwoTreeSessionsOnOneRunner(t *testing.T) {
	const items = runnerSlots + 1
	f := newFixture(t)
	dir := t.TempDir()
	release := filepath.Join(dir, "release")
	// Lets the programs end even when the test fails; they hold the workspace.
	t.Cleanup(func() { _ = os.WriteFile(release, nil, 0o600) })
	names := []string{"a", "b"}
	for _, name := range names {
		batch := make([]map[string]any, items)
		for i := range batch {
			item := fmt.Sprintf("%s%02d", name, i)
			batch[i] = f.program(item, filepath.Join(dir, "started-"+item), release)
		}
		f.model.scripts[name] = []step{func([]string) toolCall { return batchRun(batch...) }}
	}
	api := f.serve(t, strings.TrimSpace(f.rush(t, "tokens", "create", "--name", "e2e", "--scope", "run")))

	sessions, runs := map[string]string{}, map[string]string{}
	for _, name := range names {
		var session, run struct {
			ID    string `json:"id"`
			RunID string `json:"run_id"`
		}
		api.call(t, http.MethodPost, "/sessions", `{"title":"`+name+`"}`, &session)
		api.call(t, http.MethodPost, "/sessions/"+session.ID+"/runs", `{"prompt":"CALL-`+name+`"}`, &run)
		sessions[name], runs[name] = session.ID, run.RunID
	}
	for _, name := range names {
		require.Eventually(t, func() bool {
			var run struct {
				State string `json:"state"`
			}
			return api.try(http.MethodGet, "/runs/"+runs[name], "", &run) == nil && run.State == "succeeded"
		}, 30*time.Second, 100*time.Millisecond, "run %s", name)
	}
	require.Eventually(t, func() bool {
		started, _ := filepath.Glob(filepath.Join(dir, "started-*"))
		return len(started) == runnerSlots
	}, 30*time.Second, 100*time.Millisecond, "the Runner limit was not reached")
	require.NoError(t, os.WriteFile(release, nil, 0o600))

	for _, name := range names {
		require.Eventually(t, func() bool { return api.noticedAll(sessions[name], name, items) },
			45*time.Second, 200*time.Millisecond, "session %s did not get every result", name)
	}
	f.requireNothingShared(t)
	for _, name := range names {
		// The reaction marker is written just after the answer is visible.
		require.Eventually(t, func() bool {
			unreacted := -1
			f.inTree(t, sessions[name], func(count func(string) int) {
				unreacted = count(`SELECT COUNT(*) FROM batch_nodes WHERE state != 'completed' OR (notice_selected = 1 AND wake = 1 AND reacted = 0)`)
			})
			return unreacted == 0
		}, 30*time.Second, 200*time.Millisecond, "session %s kept debt", name)
		f.inTree(t, sessions[name], func(count func(string) int) {
			require.Equal(t, items+1, count(`SELECT COUNT(*) FROM batch_nodes`))
		})
	}
}

type restAPI struct{ base, token string }

func (a restAPI) try(method, path, body string, into any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, a.base+"/api/v1"+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+a.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return err
	}
	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%s %s: %s: %s", method, path, response.Status, raw)
	}
	return json.Unmarshal(raw, into)
}

func (a restAPI) call(t *testing.T, method, path, body string, into any) {
	t.Helper()
	require.NoError(t, a.try(method, path, body, into))
}

// noticedAll reports an answer of the session naming every output of name.
func (a restAPI) noticedAll(session, name string, items int) bool {
	var page struct {
		Items []struct {
			Role  string `json:"role"`
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"items"`
	}
	if a.try(http.MethodGet, "/sessions/"+session+"/messages?limit=100", "", &page) != nil {
		return false
	}
	for _, message := range page.Items {
		for _, part := range message.Parts {
			if message.Role != "assistant" || !strings.HasPrefix(part.Text, "noticed: ") {
				continue
			}
			found := 0
			for i := range items {
				if strings.Contains(part.Text, fmt.Sprintf("output-of-%s%02d", name, i)) {
					found++
				}
			}
			if found == items {
				return true
			}
		}
	}
	return false
}

// listening collects the server's stderr and sends the address it announces.
type listening struct {
	mu      sync.Mutex
	text    strings.Builder
	address chan string
	sent    bool
}

func (l *listening) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text.Write(p)
	const ready = "rush serve: listening on "
	if _, rest, ok := strings.Cut(l.text.String(), ready); ok && !l.sent {
		if address, _, whole := strings.Cut(rest, "\n"); whole {
			l.sent = true
			l.address <- strings.TrimSpace(address)
		}
	}
	return len(p), nil
}

func (l *listening) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}

// serve starts `rush serve` in the workspace and kills it with the test.
func (f *fixture) serve(t *testing.T, token string) restAPI {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	cmd, _, _ := f.command(t, ctx, "serve", "--cwd", f.cwd, "--listen", "127.0.0.1:0")
	log := &listening{address: make(chan string, 1)}
	cmd.Stderr = log
	require.NoError(t, cmd.Start())
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
		cancel()
		if t.Failed() {
			t.Logf("serve stderr: %s", log)
		}
		time.Sleep(500 * time.Millisecond)
	})
	select {
	case address := <-log.address:
		return restAPI{base: "http://" + address, token: token}
	case <-exited:
		t.Fatalf("serve exited before readiness: %s", log)
	case <-time.After(60 * time.Second):
		t.Fatalf("serve not ready: %s", log)
	}
	return restAPI{}
}
