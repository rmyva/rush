package clie2etest

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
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
	sawInjected    bool
}

const layoutInjected = "INJECTED-7c1"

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
	read, wasRead := false, false
	for _, message := range request.Messages {
		text := message.text()
		if message.Role == "user" && strings.Contains(text, layoutInjected) {
			m.mu.Lock()
			m.sawInjected = true
			m.mu.Unlock()
		}
		delegate = delegate || message.Role == "user" && strings.Contains(text, "DELEGATE")
		delegated = delegated || message.ToolCallID == "call-delegate"
		read = read || message.Role == "user" && strings.Contains(text, "READ")
		wasRead = wasRead || message.ToolCallID == "call-read"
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
	case read && !wasRead:
		webToolCall(w, "call-read", "bash", map[string]any{"description": "echo", "command": "echo refused"})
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

// With a registry that is damaged or lost, an id the shared store does not know
// may live in a tree: a run that names it is refused and writes nothing. Fails
// if openByState returns nil for an unopenable registry, or (missing) creates an
// empty one over the tree folders, or (missing single) ignores them.
func TestStoreTreeDataUnusableRegistryRefusesUnknownSession(t *testing.T) {
	for _, tc := range []struct {
		name, layout string
		missing      bool
	}{
		{name: "damaged per_tree", layout: "per_tree"},
		{name: "damaged single", layout: "single"},
		{name: "missing per_tree", layout: "per_tree", missing: true},
		{name: "missing single", layout: "single", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			layout := tc.layout
			f := newLayoutFixture(t)
			f.env[treestore.SwitchEnv] = "1"
			// "old" is a shared session; a lost registry needs tree folders.
			if tc.missing {
				f.layout(t, "per_tree")
			} else {
				f.layout(t, layout)
			}
			f.runShared(t, "old", "hello")
			f.layout(t, layout)

			dataDir := filepath.Join(f.cwd, ".rush")
			registry := filepath.Join(dataDir, "trees", "tree_registry.db")
			require.NoError(t, os.MkdirAll(filepath.Dir(registry), 0o700))
			for _, side := range []string{"-wal", "-shm"} {
				if err := os.Remove(registry + side); !os.IsNotExist(err) {
					require.NoError(t, err)
				}
			}
			if tc.missing {
				require.NotEmpty(t, f.trees(t))
				require.NoError(t, os.Remove(registry))
			} else {
				require.NoError(t, os.WriteFile(registry, []byte(strings.Repeat("not a database\n", 512)), 0o600))
			}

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
			if tc.missing {
				require.NoFileExists(t, registry)
			}
		})
	}
}

// runShared runs with the tree data switch off: the session is created in the
// shared store.
func (f *layoutFixture) runShared(t *testing.T, session, prompt string) {
	t.Helper()
	on := f.env[treestore.SwitchEnv]
	f.env[treestore.SwitchEnv] = ""
	defer func() { f.env[treestore.SwitchEnv] = on }()
	f.run(t, session, prompt)
}

// A new root session lives only in its tree database. Fails if routed drops
// CreateWithIDAndOrigin (the --session row is shared), or CreateWithOrigin (the
// run without --session leaves a shared row).
func TestStoreTreeDataCreatesRootInTree(t *testing.T) {
	f := newLayoutFixture(t)
	f.env[treestore.SwitchEnv] = "1"
	f.layout(t, "per_tree")
	f.run(t, "fresh", "hello from the new tree")
	dataDir := filepath.Join(f.cwd, ".rush")
	require.Empty(t, sharedRows(t, dataDir, "fresh"))

	rush := func(args ...string) string {
		t.Helper()
		stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch, args, f.env)
		require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
		return string(stdout)
	}
	out := rush("sessions", "show", "fresh", "--with-messages")
	require.Contains(t, out, "hello from the new tree")
	require.Contains(t, out, "waiting")
	require.Contains(t, rush("sessions", "list", "--json"), `"id":"fresh"`)
	rush("run", "--role", "smart", "--json", "--continue", "--timeout", "45s", "CONTINUE-NEW")
	require.Contains(t, rush("sessions", "show", "fresh", "--with-messages"), "CONTINUE-NEW")
	require.Empty(t, sharedRows(t, dataDir, "fresh"))
	// Fails if the step finish is written through the shared store.
	inTree(t, dataDir, "fresh", func(tree *sql.DB) {
		var answers, open int
		require.NoError(t, tree.QueryRowContext(context.Background(), `SELECT COUNT(*), COUNT(*) - COUNT(finished_at)
			FROM messages WHERE session_id = 'fresh' AND role = 'assistant'`).Scan(&answers, &open))
		require.Positive(t, answers)
		require.Zero(t, open)
	})

	rush("run", "--role", "smart", "--json", "--timeout", "45s", "generated")
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	var rows int
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT (SELECT COUNT(*) FROM sessions) + (SELECT COUNT(*) FROM messages)`).Scan(&rows))
	require.Zero(t, rows)
	require.Len(t, f.trees(t), 2)
}

// rush batch is not routed, so its owner session stays shared. Fails if
// BatchCLISession drops routed.SharedRoot.
func TestStoreTreeDataBatchOwnerStaysShared(t *testing.T) {
	f := newLayoutFixture(t)
	f.env[treestore.SwitchEnv] = "1"
	f.layout(t, "per_tree")
	program, args := "sh", `["-c","printf OWNED"]`
	if runtime.GOOS == "windows" {
		program, args = "cmd", `["/c","echo","OWNED"]`
	}
	spec := fmt.Sprintf(`{"items":[{"tool":"run_command","input":{"program":%q,"args":%s}}]}`, program, args)
	require.NoError(t, os.WriteFile(filepath.Join(f.cwd, "spec.json"), []byte(spec), 0o600))
	stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch, []string{"batch", "run", "--json", "-f", "spec.json"}, f.env)
	require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, string(stdout), "OWNED")
	conn, err := db.Connect(context.Background(), filepath.Join(f.cwd, ".rush"))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	var owners int
	require.NoError(t, conn.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM sessions WHERE title = 'rush batch'`).Scan(&owners))
	require.Equal(t, 1, owners)
}

// A session whose rows are only in its tree database is still read. Fails if app.New stops wrapping the two services (show, last),
// sessobs.Open does (status), or result_reconstruct reads conn (result).
func TestStoreTreeDataReadsTranscriptFromTree(t *testing.T) {
	f := newLayoutFixture(t)
	f.env[treestore.SwitchEnv] = "1"
	f.layout(t, "per_tree")
	f.run(t, "moved", "hello from the tree")
	dataDir := filepath.Join(f.cwd, ".rush")
	require.Empty(t, sharedRows(t, dataDir, "moved"))

	rush := func(args ...string) string {
		t.Helper()
		stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch, args, f.env)
		require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
		return string(stdout)
	}
	for _, args := range [][]string{{"sessions", "show", "moved", "--with-messages"}, {"sessions", "last", "moved"}} {
		out := rush(args...)
		require.Contains(t, out, "hello from the tree", args)
		require.Contains(t, out, "waiting", args)
	}
	rush("sessions", "status", "moved")
	require.Contains(t, rush("result", "moved", "--reconstruct", "--json"), `"last_text":"waiting"`)
}

// sharedRows lists the shared tables holding a row that names the session.
func sharedRows(t *testing.T, dataDir, sessionID string) []string {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.ReleaseConn(conn)) }()
	query := func(q string, each func([]any)) {
		t.Helper()
		rows, err := conn.QueryContext(ctx, q)
		require.NoError(t, err, q)
		defer func() { require.NoError(t, rows.Close()) }()
		columns, err := rows.Columns()
		require.NoError(t, err)
		values, targets := make([]any, len(columns)), make([]any, len(columns))
		for i := range values {
			targets[i] = &values[i]
		}
		for rows.Next() {
			require.NoError(t, rows.Scan(targets...))
			each(values)
		}
		require.NoError(t, rows.Err())
	}
	var tables, found []string
	query(`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`, func(row []any) {
		tables = append(tables, fmt.Sprintf("%s", row[0]))
	})
	for _, table := range tables {
		query(fmt.Sprintf(`SELECT * FROM %q`, table), func(row []any) {
			for _, value := range row {
				if text, ok := value.(string); ok && (text == sessionID || text == "title-"+sessionID) {
					found = append(found, table)
					return
				}
			}
		})
	}
	return found
}

// inTree runs f on the tree database of the session.
func inTree(t *testing.T, dataDir, sessionID string, f func(*sql.DB)) {
	t.Helper()
	ctx := context.Background()
	store, err := treestore.New(ctx, dataDir, 1)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	treeID, err := store.Resolve(ctx, sessionID)
	require.NoError(t, err)
	conns, err := store.Open(ctx, treeID)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Release(treeID)) }()
	f(conns.Write)
}

// A turn of a tree session is written to its tree database only, and bash and
// delegation in it are refused. Fails if RefuseTreeTools reports ok=false
// (tools run), MarkersFor returns the store unchanged (the run fails on the
// driver marker), or routed.SetBudget writes the shared store.
func TestStoreTreeDataRunsTurnInTree(t *testing.T) {
	f := newLayoutFixture(t)
	f.env[treestore.SwitchEnv] = "1"
	f.layout(t, "per_tree")
	f.run(t, "moved", "hello from the tree")
	dataDir := filepath.Join(f.cwd, ".rush")
	require.Empty(t, sharedRows(t, dataDir, "moved"))
	inTree(t, dataDir, "moved", func(tree *sql.DB) {
		_, err := tree.ExecContext(context.Background(), `UPDATE sessions SET budget_timeout_sec = 0, ended_reason = ''`)
		require.NoError(t, err)
	})

	f.run(t, "moved", "again")
	f.run(t, "moved", "DELEGATE this")
	f.run(t, "moved", "READ the config")

	require.Empty(t, sharedRows(t, dataDir, "moved"))
	inTree(t, dataDir, "moved", func(tree *sql.DB) {
		count := func(query string) (n int) {
			t.Helper()
			require.NoError(t, tree.QueryRowContext(context.Background(), query).Scan(&n), query)
			return n
		}
		messages := count(`SELECT COUNT(*) FROM messages WHERE session_id = 'moved'`)
		require.GreaterOrEqual(t, messages, 8)
		require.Equal(t, messages, count(`SELECT message_count FROM sessions WHERE id = 'moved'`))
		require.Equal(t, 45, count(`SELECT budget_timeout_sec FROM sessions WHERE id = 'moved'`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions WHERE id = 'moved' AND ended_reason != ''`))
		require.Equal(t, 2, count(`SELECT COUNT(*) FROM messages WHERE role = 'tool' AND parts LIKE '%tools and delegation are unavailable%'`))
		require.Zero(t, count(`SELECT COUNT(*) FROM batch_nodes`))
		require.Equal(t, 1, count(`SELECT COUNT(*) FROM sessions`))
	})

	// Fails if BatchResetSessionHistory drops RequireShared.
	for _, args := range [][]string{{"sessions", "reset", "moved"}} {
		stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch, args, f.env)
		require.Error(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
		// The error renderer wraps long lines.
		require.Contains(t, strings.Join(strings.Fields(stderr), ""), "treedatabase", args)
	}
	require.Empty(t, sharedRows(t, dataDir, "moved"))
}

// An inject into a tree session is queued in its tree database and the next run
// consumes it. Fails if routed.CreatePendingInject writes s.store (the shared
// foreign key fails). --interrupt writes nothing: fails if doInject drops its
// RequireShared (the message is saved before the service refuses).
func TestStoreTreeDataInjectReachesNextRun(t *testing.T) {
	f := newLayoutFixture(t)
	f.env[treestore.SwitchEnv] = "1"
	f.layout(t, "per_tree")
	f.run(t, "moved", "hello from the tree")
	dataDir := filepath.Join(f.cwd, ".rush")
	require.Empty(t, sharedRows(t, dataDir, "moved"))

	rows := func() (messages, injects int) {
		t.Helper()
		inTree(t, dataDir, "moved", func(tree *sql.DB) {
			require.NoError(t, tree.QueryRowContext(context.Background(),
				`SELECT (SELECT COUNT(*) FROM messages), (SELECT COUNT(*) FROM pending_injects)`).Scan(&messages, &injects))
		})
		return messages, injects
	}
	before, _ := rows()

	stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch,
		[]string{"sessions", "inject", "moved", "-m", "now", "--interrupt"}, f.env)
	require.Error(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, strings.Join(strings.Fields(stderr), ""), "treedatabase")
	messages, injects := rows()
	require.Equal(t, before, messages)
	require.Zero(t, injects)

	stdout, stderr, err = runCLIProcess(t, f.cwd, cliE2EDispatch,
		[]string{"sessions", "inject", "moved", "-m", layoutInjected}, f.env)
	require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
	messages, injects = rows()
	require.Equal(t, before+1, messages)
	require.Equal(t, 1, injects)

	f.run(t, "moved", "again")
	f.model.mu.Lock()
	saw := f.model.sawInjected
	f.model.mu.Unlock()
	require.True(t, saw, "the model never received the injected text")
	_, injects = rows()
	require.Zero(t, injects)
	require.Empty(t, sharedRows(t, dataDir, "moved"))
}

// The session lists and --continue see both stores. Fails if routed.List drops
// addTreeRoots (moved is not listed) or routed.GetLast drops eachTree (--continue
// writes to kept).
func TestStoreTreeDataListsAndContinuesBothStores(t *testing.T) {
	f := newLayoutFixture(t)
	f.env[treestore.SwitchEnv] = "1"
	f.layout(t, "per_tree")
	f.runShared(t, "kept", "hello from shared")
	// updated_at has one second resolution.
	time.Sleep(1100 * time.Millisecond)
	f.run(t, "moved", "hello from the tree")
	dataDir := filepath.Join(f.cwd, ".rush")
	require.Empty(t, sharedRows(t, dataDir, "moved"))
	require.NotEmpty(t, sharedRows(t, dataDir, "kept"))

	rush := func(args ...string) (string, string, error) {
		t.Helper()
		stdout, stderr, err := runCLIProcess(t, f.cwd, cliE2EDispatch, args, f.env)
		return string(stdout), string(stderr), err
	}
	continueLast := func(prompt string) {
		t.Helper()
		stdout, stderr, err := rush("run", "--role", "smart", "--json", "--continue", "--timeout", "45s", prompt)
		require.NoError(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
	}
	transcript := func(id string) string {
		t.Helper()
		stdout, stderr, err := rush("sessions", "show", id, "--with-messages")
		require.NoError(t, err, stderr)
		return stdout
	}

	stdout, stderr, err := rush("sessions", "list", "--json")
	require.NoError(t, err, stderr)
	require.Contains(t, stdout, `"id":"kept"`)
	require.Contains(t, stdout, `"id":"moved"`)

	continueLast("CONTINUE-TREE")
	require.Contains(t, transcript("moved"), "CONTINUE-TREE")
	require.NotContains(t, transcript("kept"), "CONTINUE-TREE")

	// Fails if GetLast lets a tree session win regardless of its activity.
	time.Sleep(1100 * time.Millisecond)
	f.run(t, "kept", "again")
	continueLast("CONTINUE-SHARED")
	require.Contains(t, transcript("kept"), "CONTINUE-SHARED")

	// A tree that cannot be opened is named. Fails if sessions list drops the
	// warning, or ResolveSession reports "no sessions found" instead.
	var tree string
	for _, dir := range f.trees(t) {
		conn, err := migrater.OpenReadDB(filepath.Join(dataDir, "trees", dir, "tree.db"))
		require.NoError(t, err)
		var n int
		require.NoError(t, conn.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM sessions`).Scan(&n))
		require.NoError(t, conn.Close())
		if n > 0 {
			tree = filepath.Join(dataDir, "trees", dir, "tree.db")
		}
	}
	require.NotEmpty(t, tree)
	for _, side := range []string{"-wal", "-shm"} {
		if err := os.Remove(tree + side); !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	require.NoError(t, os.WriteFile(tree, []byte(strings.Repeat("not a database\n", 512)), 0o600))

	stdout, stderr, err = rush("sessions", "list", "--json")
	require.NoError(t, err, stderr)
	require.Contains(t, stdout, `"id":"kept"`)
	require.Contains(t, strings.Join(strings.Fields(stderr), ""), "treesession(s)moved")

	before := transcript("kept")
	stdout, stderr, err = rush("run", "--role", "smart", "--continue", "--timeout", "45s", "lost")
	require.Error(t, err, "stdout: %s\nstderr: %s", stdout, stderr)
	require.Contains(t, strings.Join(strings.Fields(stderr), ""), "whichsessionisthelast")
	require.Equal(t, before, transcript("kept"))
}
