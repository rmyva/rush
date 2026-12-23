package treee2etest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// The turn usage, prompt and completion, of "shared-s" and "tree-s". A
// prompt token costs $1 and a completion token $2: shared is 110 tokens and
// $120, tree 2200 tokens and $2400.
var reportUsage = map[string][2]int{"shared": {100, 10}, "tree": {2000, 200}}

// reportFixture holds one shared and one tree session, both made by `rush run`.
func reportFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t)
	server := httptest.NewServer(usageModel(f.model))
	t.Cleanup(server.Close)
	path := filepath.Join(f.cwd, "rush.json")
	config, err := os.ReadFile(path)
	require.NoError(t, err)
	config = regexp.MustCompile(`"base_url":"[^"]*"`).ReplaceAll(config, []byte(`"base_url":"`+server.URL+`"`))
	priced := strings.Replace(string(config), `"name":"chat",`, `"name":"chat","cost_per_1m_in":1000000,"cost_per_1m_out":2000000,`, 1)
	require.NotEqual(t, string(config), priced)
	require.NoError(t, os.WriteFile(path, []byte(priced), 0o600))

	// Without the switch a new root keeps its data in the shared store.
	shared := *f
	shared.env = append(slices.Clone(f.env), treestore.SwitchEnv+"=")
	shared.run(t, "shared-s", "CALL-shared")
	f.run(t, "tree-s", "CALL-tree")
	f.inTree(t, "tree-s", func(count func(string) int) {
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE id = 'tree-s'`))
	})
	return f
}

// usageModel answers like model, with the usage of reportUsage on the last chunk
// of a turn and none for other requests.
func usageModel(m *model) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var request struct {
			Messages []chatMessage     `json:"messages"`
			Tools    []json.RawMessage `json:"tools"`
		}
		_ = json.Unmarshal(body, &request)
		var usage [2]int
		for _, message := range request.Messages {
			for name, u := range reportUsage {
				if len(request.Tools) > 0 && message.Role == "user" && strings.Contains(message.text(), "CALL-"+name) {
					usage = u
				}
			}
		}
		recorded := httptest.NewRecorder()
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		m.ServeHTTP(recorded, r)
		w.Header().Set("Content-Type", "text/event-stream")
		for _, line := range strings.Split(recorded.Body.String(), "\n\n") {
			var event map[string]any
			if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event) != nil {
				if line != "" {
					_, _ = io.WriteString(w, line+"\n\n")
				}
				continue
			}
			delete(event, "usage")
			choices, _ := event["choices"].([]any)
			if len(choices) == 1 && choices[0].(map[string]any)["finish_reason"] != nil {
				event["usage"] = map[string]any{
					"prompt_tokens": usage[0], "completion_tokens": usage[1], "total_tokens": usage[0] + usage[1],
				}
			}
			raw, _ := json.Marshal(event)
			_, _ = io.WriteString(w, "data: "+string(raw)+"\n\n")
		}
	})
}

func decode[T any](t *testing.T, raw string) T {
	t.Helper()
	var out T
	require.NoError(t, json.Unmarshal([]byte(raw), &out), raw)
	return out
}

type statsOutput struct {
	Total struct {
		Sessions         int     `json:"total_sessions"`
		PromptTokens     int     `json:"total_prompt_tokens"`
		CompletionTokens int     `json:"total_completion_tokens"`
		Cost             float64 `json:"total_cost"`
		Messages         int     `json:"total_messages"`
		AvgTokens        float64 `json:"avg_tokens_per_session"`
		AvgMessages      float64 `json:"avg_messages_per_session"`
	} `json:"total"`
	ByDay []struct {
		Sessions int     `json:"session_count"`
		Cost     float64 `json:"cost"`
	} `json:"usage_by_day"`
	ByModel []struct {
		Model    string `json:"model"`
		Messages int    `json:"message_count"`
	} `json:"usage_by_model"`
	Incomplete string `json:"incomplete"`
}

// stats runs `rush stats` and reads the data of the page it wrote.
func (f *fixture) stats(t *testing.T) (statsOutput, string) {
	t.Helper()
	quiet := *f
	// No browser is found on this PATH.
	quiet.env = append(slices.Clone(f.env), "PATH="+f.data)
	_, stderr := quiet.output(t, "stats")
	page, err := os.ReadFile(filepath.Join(f.data, "stats", "index.html"))
	require.NoError(t, err)
	found := regexp.MustCompile(`const stats = (\{.*\});`).FindSubmatch(page)
	require.NotNil(t, found)
	return decode[statsOutput](t, string(found[1])), stderr
}

type costOutput struct {
	Sessions int     `json:"sessions"`
	Tokens   int     `json:"tokens"`
	Cost     float64 `json:"cost_usd"`
}

type cacheOutput struct {
	Total struct {
		Messages int     `json:"messages"`
		Input    int     `json:"input_tokens"`
		Output   int     `json:"output_tokens"`
		Cost     float64 `json:"cost_usd"`
	} `json:"total"`
	ByModel []json.RawMessage `json:"by_model"`
}

type auditOutput []struct {
	Sessions []struct {
		ID       string `json:"id"`
		Messages int    `json:"message_count"`
	} `json:"sessions"`
	Findings []struct {
		SessionID string `json:"session_id"`
		Detail    string `json:"detail"`
	} `json:"findings"`
	Summary struct {
		Scanned int `json:"scanned"`
	} `json:"summary"`
	Incomplete string `json:"incomplete"`
}

func (a auditOutput) ids() (ids []string) {
	for _, s := range a[0].Sessions {
		ids = append(ids, s.ID)
	}
	return ids
}

// Fails if gatherAllStats skips the trees, `sessions cost` lists shared only,
// UsageByModelInRange or UsageByDayInRange reads shared only, or auditScanTrees
// appends nothing.
func TestReportsAddSharedAndTreeSessions(t *testing.T) {
	f := reportFixture(t)

	stats, _ := f.stats(t)
	require.Empty(t, stats.Incomplete)
	require.Equal(t, 2, stats.Total.Sessions)
	require.Equal(t, 2100, stats.Total.PromptTokens)
	require.Equal(t, 210, stats.Total.CompletionTokens)
	require.InDelta(t, 2520, stats.Total.Cost, 0.001)
	require.Equal(t, 4, stats.Total.Messages)
	require.InDelta(t, 1155, stats.Total.AvgTokens, 0.001)
	require.InDelta(t, 2, stats.Total.AvgMessages, 0.001)
	require.Len(t, stats.ByModel, 1, "one model is one row")
	require.Equal(t, 2, stats.ByModel[0].Messages)
	days, cost := 0, 0.0
	for _, day := range stats.ByDay {
		days, cost = days+day.Sessions, cost+day.Cost
	}
	require.Equal(t, 2, days)
	require.InDelta(t, 2520, cost, 0.001)

	total := decode[costOutput](t, f.rush(t, "sessions", "cost", "--by", "total", "--json"))
	require.Equal(t, 2, total.Sessions)
	require.Equal(t, 2310, total.Tokens)
	require.InDelta(t, 2520, total.Cost, 0.001)
	top := decode[[]struct {
		ID   string  `json:"id"`
		Cost float64 `json:"cost_usd"`
	}](t, f.rush(t, "sessions", "cost", "--by", "session", "--top", "1", "--json"))
	require.Len(t, top, 1)
	require.Equal(t, "tree-s", top[0].ID)
	require.InDelta(t, 2400, top[0].Cost, 0.001)

	cache := decode[cacheOutput](t, f.rush(t, "sessions", "cache", "--json"))
	require.Equal(t, 2, cache.Total.Messages)
	require.Equal(t, 2100, cache.Total.Input)
	require.Equal(t, 210, cache.Total.Output)
	require.InDelta(t, 2520, cache.Total.Cost, 0.001)
	require.Len(t, cache.ByModel, 1)
	byDay := decode[[]struct {
		Input int `json:"input_tokens"`
	}](t, f.rush(t, "sessions", "cache", "--by", "day", "--json"))
	input := 0
	for _, day := range byDay {
		input += day.Input
	}
	require.Equal(t, 2100, input)

	audit := decode[auditOutput](t, f.rush(t, "sessions", "audit", "--all", "--json"))
	require.Contains(t, audit.ids(), "shared-s")
	require.Contains(t, audit.ids(), "tree-s")
	require.Equal(t, len(audit[0].Sessions), audit[0].Summary.Scanned)
	one := decode[auditOutput](t, f.rush(t, "sessions", "audit", "tree-s", "--json"))
	require.Equal(t, []string{"tree-s"}, one.ids())
	require.Equal(t, 2, one[0].Sessions[0].Messages)

	// Fails if sessionEndReasons reads shared only.
	exit := func(id string) string {
		return decode[struct {
			Reason string `json:"exit_reason"`
		}](t, f.rush(t, "sessions", "status", id, "--json")).Reason
	}
	require.NotEmpty(t, exit("shared-s"))
	require.Equal(t, exit("shared-s"), exit("tree-s"))
}

// Fails if any of these commands drops the UnreadableError of a broken tree.
func TestReportsWarnAboutUnreadableTree(t *testing.T) {
	f := reportFixture(t)
	ctx := context.Background()
	store, err := treestore.New(ctx, f.data, 1)
	require.NoError(t, err)
	treeID, err := store.Resolve(ctx, "tree-s")
	require.NoError(t, err)
	require.NoError(t, store.Close())
	sum := sha256.Sum256([]byte(treeID))
	path := filepath.Join(f.data, "trees", hex.EncodeToString(sum[:16]), "tree.db")
	require.FileExists(t, path)
	_ = os.Remove(path + "-wal")
	_ = os.Remove(path + "-shm")
	require.NoError(t, os.WriteFile(path, []byte(strings.Repeat("not a database ", 1000)), 0o600))

	warned := func(stderr string) {
		t.Helper()
		require.Contains(t, stderr, "the totals are incomplete")
		require.Contains(t, stderr, "tree-s")
	}
	stats, stderr := f.stats(t)
	warned(stderr)
	require.Equal(t, 1, stats.Total.Sessions)
	require.Contains(t, stats.Incomplete, "tree-s")
	for _, args := range [][]string{
		{"sessions", "cost", "--by", "total", "--json"},
		{"sessions", "cache", "--json"},
		{"sessions", "cache", "--by", "day", "--json"},
		{"sessions", "audit", "--all", "--json"},
	} {
		_, stderr := f.output(t, args...)
		warned(stderr)
	}
}

// Fails if auditScanDB drops the findings of a tree database.
func TestAuditFindsRepeatedViewInTreeSession(t *testing.T) {
	f := newFixture(t)
	require.NoError(t, os.WriteFile(filepath.Join(f.cwd, "note.txt"), []byte("omega marker\n"), 0o600))
	view := func([]string) toolCall { return toolCall{"view", map[string]any{"file_path": "note.txt"}} }
	f.model.scripts["views"] = []step{view, view, view}
	f.run(t, "t", "CALL-views")

	audit := decode[auditOutput](t, f.rush(t, "sessions", "audit", "--all", "--json"))
	require.True(t, slices.ContainsFunc(audit[0].Findings, func(finding struct {
		SessionID string `json:"session_id"`
		Detail    string `json:"detail"`
	},
	) bool {
		return finding.SessionID == "t" && strings.Contains(finding.Detail, "note.txt")
	}), "%+v", audit[0].Findings)
}

// A run whose child works, then is killed, has a live delegation in the tree. Fails
// if BatchRuntimeFacts or ReadDelegationEvidence reads the shared store.
func TestStatusAndWhyReadTreeBatch(t *testing.T) {
	f := newFixture(t)
	held, release := make(chan struct{}), make(chan struct{})
	signal := sync.OnceFunc(func() { close(held) })
	unblock := sync.OnceFunc(func() { close(release) })
	// Runs before the model server closes.
	t.Cleanup(unblock)
	f.model.scripts["deleg"] = []step{func([]string) toolCall {
		return toolCall{"agent", map[string]any{"prompt": "CALL-childrun"}}
	}}
	f.model.scripts["childrun"] = []step{func([]string) toolCall {
		signal()
		<-release
		return toolCall{"view", map[string]any{"file_path": "child.txt"}}
	}}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd, stdout, stderr := f.command(t, ctx, "run", "--role", "smart", "--json", "--session", "t", "--timeout", "45s", "CALL-deleg")
	require.NoError(t, cmd.Start())
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case <-held:
	case err := <-exited:
		t.Fatalf("the run ended before the child asked the model: %v\nstdout: %s\nstderr: %s", err, stdout, stderr)
	}
	require.Contains(t, f.rush(t, "sessions", "why", "t"), "batch live")
	require.NoError(t, cmd.Process.Kill())
	<-exited

	status := decode[struct {
		Phase string `json:"phase"`
		Batch struct {
			Terminal any               `json:"terminal"`
			Roots    []json.RawMessage `json:"roots"`
		} `json:"batch"`
		Activity *struct {
			Live *int `json:"live"`
		} `json:"delegation_activity"`
	}](t, f.rush(t, "sessions", "status", "t", "--json"))
	require.Equal(t, false, status.Batch.Terminal)
	require.Len(t, status.Batch.Roots, 1)
	require.Equal(t, "waiting", status.Phase)
	require.NotNil(t, status.Activity)
	require.NotNil(t, status.Activity.Live)
	require.Equal(t, 1, *status.Activity.Live)
}
