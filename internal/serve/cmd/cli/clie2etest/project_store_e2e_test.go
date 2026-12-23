package clie2etest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

func TestProjectStoreCLIEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		env  map[string]string
		want func(*testing.T, string, string)
	}{
		{
			name: "default unchanged",
			args: []string{"sessions", "locks"},
			want: func(t *testing.T, cwd, root string) {
				// Removing the opt-in guard would divert default data from <cwd>/.rush.
				require.FileExists(t, filepath.Join(cwd, ".rush", "rush_store_v1.db"))
				entries, err := os.ReadDir(root)
				require.NoError(t, err)
				require.Empty(t, entries)
			},
		},
		{
			name: "opt in",
			args: []string{"sessions", "locks"},
			env:  map[string]string{"RUSH_PROJECT_STORE": "1"},
			want: func(t *testing.T, cwd, root string) {
				// Removing userProjectDataDir routing would leave the opt-in store uncreated.
				entries, err := os.ReadDir(root)
				require.NoError(t, err)
				require.NotEmpty(t, entries)
				pointer, ok := readPointer(filepath.Join(cwd, ".rush", "project-store.json"))
				require.True(t, ok)
				require.FileExists(t, filepath.Join(pointer, "rush_store_v1.db"))
			},
		},
		{
			name: "relink",
			args: nil,
			env:  map[string]string{"RUSH_PROJECT_STORE": "1"},
			want: func(t *testing.T, old, new string) {
				// Removing projects relink would leave the moved project without a store pointer.
				store, ok := readPointer(filepath.Join(new, ".rush", "project-store.json"))
				require.True(t, ok)
				require.FileExists(t, filepath.Join(store, "rush_store_v1.db"))
				require.DirExists(t, filepath.Join(old, ".rush"))
			},
		},
		{
			name: "fallback",
			args: []string{"sessions", "locks"},
			env:  map[string]string{"RUSH_PROJECT_STORE": "1", "RUSH_PROJECT_DATA_DIR": "__BLOCKED_PATH__"},
			want: func(t *testing.T, cwd, _ string) {
				// Returning the local fallback when the configured store cannot be created preserves startup.
				require.FileExists(t, filepath.Join(cwd, ".rush", "rush_store_v1.db"))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			cwd := filepath.Join(base, "repo")
			root := filepath.Join(base, "project-data")
			old, moved := filepath.Join(base, "old"), filepath.Join(base, "moved")
			for _, dir := range []string{cwd, old, moved, root} {
				require.NoError(t, os.MkdirAll(dir, 0o700))
			}
			require.NoError(t, os.WriteFile(filepath.Join(base, "blocked"), []byte("not a directory"), 0o600))
			extra := map[string]string{
				"RUSH_GLOBAL_DATA":      filepath.Join(base, "global-data"),
				"RUSH_GLOBAL_CONFIG":    filepath.Join(base, "global-config"),
				"RUSH_PROJECT_DATA_DIR": root,
			}
			for key, value := range tc.env {
				if value == "__BLOCKED_PATH__" {
					extra[key] = filepath.Join(base, "blocked", "file")
				} else {
					extra[key] = value
				}
			}
			args := tc.args
			if tc.name == "relink" {
				args = []string{"projects", "relink", old, moved}
			}
			if tc.name == "relink" {
				_, stderr, err := runCLIProcess(t, old, cliE2EDispatch, []string{"sessions", "locks"}, extra)
				require.NoError(t, err, stderr)
			}
			_, stderr, err := runCLIProcess(t, cwd, cliE2EDispatch, args, extra)
			require.NoError(t, err, stderr)
			if tc.name == "default unchanged" {
				_, _, err = runCLIProcess(t, cwd, cliE2EDispatch, []string{"projects"}, extra)
				require.NoError(t, err)
			}
			if tc.name == "opt in" {
				_, _, err = runCLIProcess(t, cwd, cliE2EDispatch, []string{"projects"}, extra)
				require.NoError(t, err)
			}
			wantRoot := root
			if tc.name == "relink" {
				wantRoot = moved
			}
			tc.want(t, func() string {
				if tc.name == "relink" {
					return old
				}
				return cwd
			}(), wantRoot)
			if tc.name == "relink" {
				_, stderr, err = runCLIProcess(t, moved, cliE2EDispatch, []string{"sessions", "locks"}, extra)
				require.NoError(t, err, stderr)
				require.NoFileExists(t, filepath.Join(moved, ".rush", "rush_store_v1.db"))
			}
		})
	}
}

// Fails if userProjectDataDir stops looking for a local store before it
// creates a new one: the project's existing sessions would disappear from view.
func TestProjectStoreOptInKeepsExistingSessions(t *testing.T) {
	base := t.TempDir()
	cwd, root := filepath.Join(base, "repo"), filepath.Join(base, "project-data")
	for _, dir := range []string{cwd, root} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	env := map[string]string{
		"RUSH_GLOBAL_DATA":      filepath.Join(base, "global-data"),
		"RUSH_GLOBAL_CONFIG":    filepath.Join(base, "global-config"),
		"RUSH_PROJECT_DATA_DIR": root,
	}
	_, stderr, err := runCLIProcess(t, cwd, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	env["RUSH_PROJECT_STORE"] = "1"
	_, stderr, err = runCLIProcess(t, cwd, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	require.NoFileExists(t, filepath.Join(cwd, ".rush", "project-store.json"))
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func readPointer(path string) (string, bool) {
	data, err := os.ReadFile(path)
	return strings.TrimSpace(string(data)), err == nil
}

func TestLinkedWorktreeUsesMainProjectStoreCLI(t *testing.T) {
	base := t.TempDir()
	main := filepath.Join(base, "main")
	worktree := filepath.Join(base, "linked")
	dataRoot := filepath.Join(base, "project-data")
	for _, dir := range []string{main, dataRoot} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	runGit := func(args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := platform.Command(ctx, "git", args...)
		cmd.Dir = main
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
	runGit("init")
	runGit("config", "core.autocrlf", "false")
	runGit("-c", "user.name=E2E", "-c", "user.email=e2e@example.invalid", "commit", "--allow-empty", "-m", "root")
	runGit("worktree", "add", "-b", "linked", worktree)
	env := map[string]string{
		"RUSH_GLOBAL_DATA":      filepath.Join(base, "global-data"),
		"RUSH_GLOBAL_CONFIG":    filepath.Join(base, "global-config"),
		"RUSH_PROJECT_STORE":    "1",
		"RUSH_PROJECT_DATA_DIR": dataRoot,
		cliE2EDeployedEnv:       "1",
	}
	_, stderr, err := runCLIProcess(t, main, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	store, ok := readPointer(filepath.Join(main, ".rush", "project-store.json"))
	require.True(t, ok)
	require.NoError(t, os.Remove(filepath.Join(store, "rush_store_v1.db")))
	for _, side := range []string{"rush_store_v1.db-wal", "rush_store_v1.db-shm"} {
		if err := os.Remove(filepath.Join(store, side)); !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	// Without the main checkout's pointer the store is created in <main>/.rush.
	_, stderr, err = runCLIProcess(t, worktree, cliE2EDispatch, []string{"sessions", "locks"}, env)
	require.NoError(t, err, stderr)
	require.FileExists(t, filepath.Join(store, "rush_store_v1.db"))
	require.NoFileExists(t, filepath.Join(worktree, ".rush", "rush_store_v1.db"))
}

const layoutChildReport = "layout-child-report-7f3a"

// layoutModel is the fake provider of the store layout tests. The chat model
// "chat" delegates when asked to; the sub-agent answers with a fixed report.
type layoutModel struct {
	mu             sync.Mutex
	parentSawChild bool
}

func (m *layoutModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var request struct {
		Model    string            `json:"model"`
		Messages []webMessage      `json:"messages"`
		Tools    []json.RawMessage `json:"tools"`
	}
	_ = json.Unmarshal(body, &request)
	w.Header().Set("Content-Type", "text/event-stream")
	if len(request.Tools) == 0 {
		webText(w, "ok")
		return
	}
	if request.Model != "chat" {
		webText(w, layoutChildReport)
		return
	}
	delegate, delegated, reported := false, false, false
	for _, message := range request.Messages {
		text := message.text()
		delegate = delegate || message.Role == "user" && strings.Contains(text, "DELEGATE")
		delegated = delegated || message.ToolCallID == "call-delegate"
		reported = reported || message.Role != "system" && strings.Contains(text, layoutChildReport)
	}
	switch {
	case reported:
		m.mu.Lock()
		m.parentSawChild = true
		m.mu.Unlock()
		webText(w, "parent done")
	case delegate && !delegated:
		webToolCall(w, "call-delegate", "agent", map[string]any{"prompt": "report back"})
	default:
		webText(w, "waiting")
	}
}

type layoutFixture struct {
	cwd, config string
	env         map[string]string
	model       *layoutModel
}

func newLayoutFixture(t *testing.T) *layoutFixture {
	t.Helper()
	base := t.TempDir()
	f := &layoutFixture{cwd: filepath.Join(base, "workspace"), model: &layoutModel{}}
	require.NoError(t, os.MkdirAll(f.cwd, 0o700))
	server := httptest.NewServer(f.model)
	t.Cleanup(server.Close)
	model := func(id string) string {
		return fmt.Sprintf(`{"id":%q,"name":%q,"context_window":200000,"default_max_tokens":1000}`, id, id)
	}
	f.config = fmt.Sprintf(`"providers":{"local":{"id":"local","name":"Local","type":"openai-compat","base_url":%q,"api_key":"test-only","discover_models":false,"models":[%s,%s]}},"models":{"smart":{"provider":"local","model":"chat"},"fast":{"provider":"local","model":"probe"},"worker":{"provider":"local","model":"probe"}}`,
		server.URL, model("chat"), model("probe"))
	global := filepath.Join(base, "global-config")
	f.env = map[string]string{
		"RUSH_GLOBAL_DIR": "", "RUSH_GLOBAL_DATA": filepath.Join(base, "global-data"), "RUSH_GLOBAL_CONFIG": global,
		"XDG_DATA_HOME": filepath.Join(base, "global-data"), "XDG_CONFIG_HOME": global,
		"HOME": filepath.Join(base, "home"), "USERPROFILE": filepath.Join(base, "home"),
		"RUSH_PROVIDER_CACHE_ONLY": "1",
	}
	return f
}

// layout rewrites the project config; an empty value leaves the option unset.
func (f *layoutFixture) layout(t *testing.T, value string) {
	t.Helper()
	options := `"disable_default_providers":true`
	if value != "" {
		options += fmt.Sprintf(`,"store":{"layout":%q}`, value)
	}
	if err := os.Remove(filepath.Join(f.cwd, "rush.ktav")); !os.IsNotExist(err) {
		require.NoError(t, err)
	}
	require.NoError(t, os.WriteFile(filepath.Join(f.cwd, "rush.json"), []byte(`{"options":{`+options+`},`+f.config+`}`), 0o600))
}

func (f *layoutFixture) run(t *testing.T, session, prompt string) {
	t.Helper()
	stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch,
		[]string{"run", "--role", "smart", "--json", "--session", session, "--timeout", "45s", prompt}, f.env)
	require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
}

// trees lists the tree directories under the data directory.
func (f *layoutFixture) trees(t *testing.T) []string {
	t.Helper()
	root := filepath.Join(f.cwd, ".rush", "trees")
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			require.Regexp(t, regexp.MustCompile(`^[0-9a-f]{32}$`), e.Name())
			require.FileExists(t, filepath.Join(root, e.Name(), "tree.db"))
			out = append(out, e.Name())
		}
	}
	return out
}

func TestStoreLayoutSingleCreatesNoTreeFiles(t *testing.T) {
	for _, layout := range []string{"", "single"} {
		t.Run("layout="+layout, func(t *testing.T) {
			f := newLayoutFixture(t)
			f.layout(t, layout)
			f.run(t, "plain", "hello")
			// Fails if OpenForLayout stops checking for per_tree.
			require.NoDirExists(t, filepath.Join(f.cwd, ".rush", "trees"))
		})
	}
}

// Fails if createWithOrigin drops its indexTree call.
func TestStoreLayoutPerTreeCreatesATreePerRoot(t *testing.T) {
	f := newLayoutFixture(t)
	f.layout(t, "per_tree")
	f.run(t, "Tree-Case", "hello")
	require.Len(t, f.trees(t), 1)
	// Ids that differ only in case must not share a directory on Windows.
	f.run(t, "tree-case", "hello")
	require.Len(t, f.trees(t), 2)

	store, err := treestore.New(context.Background(), filepath.Join(f.cwd, ".rush"), 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	for _, id := range []string{"Tree-Case", "tree-case"} {
		tree, err := store.Resolve(context.Background(), id)
		require.NoError(t, err)
		require.Equal(t, id, tree)
	}
}

// A session made before the switch is in no tree. Delegating from it must still
// work. Fails if indexTree creates a tree for a child (ignores parentID).
func TestStoreLayoutSwitchKeepsDelegation(t *testing.T) {
	f := newLayoutFixture(t)
	f.layout(t, "single")
	f.run(t, "old-session", "hello")
	f.layout(t, "per_tree")
	f.run(t, "old-session", "DELEGATE this")

	f.model.mu.Lock()
	sawChild := f.model.parentSawChild
	f.model.mu.Unlock()
	require.True(t, sawChild, "the parent never received the sub-agent report")
	require.Empty(t, f.trees(t))

	dataDir := filepath.Join(f.cwd, ".rush")
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	var child string
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT id FROM sessions WHERE parent_session_id = ? ORDER BY id LIMIT 1`, "old-session").Scan(&child))
	store, err := treestore.New(context.Background(), dataDir, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	_, err = store.Resolve(context.Background(), child)
	require.ErrorIs(t, err, treestore.ErrUnknownSession)
}

// An unusable registry must not stop a run. Fails if OpenForLayout's failure
// becomes an error of app.New.
func TestStoreLayoutUnusableRegistryStillRuns(t *testing.T) {
	f := newLayoutFixture(t)
	f.layout(t, "per_tree")
	dataDir := filepath.Join(f.cwd, ".rush")
	require.NoError(t, os.MkdirAll(dataDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "trees"), []byte("not a directory"), 0o600))
	f.run(t, "plain", "hello")
}

// Fails if the loader stops validating the layout.
func TestStoreLayoutRejectsUnknownValue(t *testing.T) {
	f := newLayoutFixture(t)
	f.layout(t, "per-tree")
	_, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch, []string{"sessions", "locks"}, f.env)
	require.Error(t, err)
	// The CLI error renderer capitalises the first word.
	require.Contains(t, stderr, "store.layout must be single or per_tree")
}

// With a registry that cannot be opened, an id the shared store does not know
// may live in a tree: a run that names it is refused and writes nothing. Fails
// if openByState returns nil for an unopenable registry.
func TestStoreTreeDataDamagedRegistryRefusesUnknownSession(t *testing.T) {
	for _, layout := range []string{"per_tree", "single"} {
		t.Run(layout, func(t *testing.T) {
			f := newLayoutFixture(t)
			f.env[treestore.SwitchEnv] = "1"
			f.layout(t, layout)
			f.run(t, "old", "hello")

			dataDir := filepath.Join(f.cwd, ".rush")
			registry := filepath.Join(dataDir, "trees", "tree_registry.db")
			require.NoError(t, os.MkdirAll(filepath.Dir(registry), 0o700))
			for _, side := range []string{"-wal", "-shm"} {
				if err := os.Remove(registry + side); !os.IsNotExist(err) {
					require.NoError(t, err)
				}
			}
			require.NoError(t, os.WriteFile(registry, []byte(strings.Repeat("not a database\n", 512)), 0o600))

			conn, err := db.Connect(context.Background(), dataDir)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
			count := func(query string) (n int) {
				t.Helper()
				require.NoError(t, conn.QueryRowContext(context.Background(), query).Scan(&n))
				return n
			}
			const rows = `SELECT (SELECT COUNT(*) FROM sessions) + (SELECT COUNT(*) FROM messages)`
			before := count(rows)

			stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch,
				[]string{"run", "--role", "smart", "--session", "fresh", "--timeout", "45s", "hello"}, f.env)
			require.Error(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
			// The error renderer wraps long lines, even inside a path.
			joined := strings.Join(strings.Fields(stderr), "")
			require.Contains(t, joined, "tree_registry.db")
			require.Contains(t, joined, "mayalreadyexist")
			require.Equal(t, before, count(rows))

			// A known session and a generated id still run.
			f.run(t, "old", "hello again")
			stdout, stderr, err = runCLIProcess(t, f.cwd, cliE2EDispatch,
				[]string{"run", "--role", "smart", "--json", "--timeout", "45s", "hello"}, f.env)
			require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
			require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE parent_session_id IS NULL AND id != 'old'`))
		})
	}
}
