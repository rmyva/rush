package agent

import (
	"context"
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy"
	"charm.land/fantasy/providers/openaicompat"
	"charm.land/x/vcr"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/config"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/PHPCraftdream/rush/internal/store/filetracker"
	"github.com/PHPCraftdream/rush/internal/store/history"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"

	_ "github.com/joho/godotenv/autoload"
)

// fakeEnv is an environment for testing.
type fakeEnv struct {
	workingDir  string
	sessions    session.Service
	messages    message.Service
	permissions permission.Service
	history     history.Service
	filetracker *filetracker.Service
	// conn is the raw DB handle backing sessions/messages/etc. Exposed so
	// tests can simulate a DB failure (e.g. durable-enqueue errors) by
	// closing it directly — session.Service has no exported accessor for
	// its underlying *sql.DB.
	conn *sql.DB
	// dbDir is the directory conn was opened against. Exposed so a test
	// that closed conn to simulate an outage can reopen a fresh connection
	// to the SAME database file (db.Connect(ctx, dbDir)) rather than
	// accidentally standing up an unrelated, empty database.
	dbDir string
	// cleanup is the owning test's t.Cleanup. testSessionAgent uses it to
	// join the agent's background goroutines (e.g. a title generation
	// outliving its bounded join) before the DB is released: on Windows a
	// goroutine still holding rush.db makes TempDir removal fail.
	cleanup func(func())
	// cleanupSafe prevents releasing the shared test DB while a pump worker
	// may still be using it; pump tests set it false until terminal join.
	cleanupSafe *atomic.Bool
}

type builderFunc func(t *testing.T, r *vcr.Recorder) (fantasy.LanguageModel, error)

type modelPair struct {
	name       string
	smartModel builderFunc
	fastModel  builderFunc
}

func hyperBuilder(model string) builderFunc {
	return func(t *testing.T, r *vcr.Recorder) (fantasy.LanguageModel, error) {
		provider, err := openaicompat.New(
			openaicompat.WithBaseURL("https://hyper.charm.land/v1"),
			openaicompat.WithAPIKey(os.Getenv("RUSH_HYPER_API_KEY")),
			openaicompat.WithHTTPClient(&http.Client{Transport: r}),
		)
		if err != nil {
			return nil, err
		}
		return provider.LanguageModel(t.Context(), model)
	}
}

// testHookTimeout is the batch runner's commit and control watchdog in test
// installs: a wall-clock second is shorter than one fsync on a loaded host.
const testHookTimeout = 30 * time.Second

var (
	testDBTemplateOnce sync.Once
	testDBTemplate     string
)

// seedTestDB copies a database migrated once per process into dbDir: a fresh
// Connect replays every migration, seconds under -race, for each test.
// Without a template (isolation root missing, build failed) dbDir stays empty
// and Connect migrates it as before.
func seedTestDB(t *testing.T, dbDir string) {
	t.Helper()
	testDBTemplateOnce.Do(func() {
		cache := os.Getenv("RUSH_CACHE_DIR")
		if cache == "" {
			return
		}
		dir, err := os.MkdirTemp(cache, "dbtemplate-*")
		if err != nil {
			return
		}
		if _, err := db.Connect(context.Background(), dir); err != nil {
			return
		}
		if err := db.Release(dir); err != nil {
			return
		}
		testDBTemplate = storepath.DataDirPath(dir, storepath.ActiveFilename)
	})
	if testDBTemplate == "" {
		return
	}
	data, err := os.ReadFile(testDBTemplate)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(storepath.DataDirPath(dbDir, storepath.ActiveFilename), data, 0o600))
}

// The seeded file is a complete schema: same objects as a freshly migrated
// database, and the template path is actually taken.
func TestSeedTestDBMatchesFreshMigration(t *testing.T) {
	seeded := t.TempDir()
	seedTestDB(t, seeded)
	require.NotEmpty(t, testDBTemplate, "template must be built under the isolated test root")
	info, err := os.Stat(storepath.DataDirPath(seeded, storepath.ActiveFilename))
	require.NoError(t, err)
	require.NotZero(t, info.Size())

	schema := func(dir string) []string {
		conn, err := db.Connect(t.Context(), dir)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Release(dir) })
		rows, err := conn.QueryContext(t.Context(), "SELECT type||'|'||name||'|'||COALESCE(sql,'') FROM sqlite_master ORDER BY type, name")
		require.NoError(t, err)
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			require.NoError(t, rows.Scan(&s))
			out = append(out, s)
		}
		require.NoError(t, rows.Err())
		return out
	}
	want := schema(t.TempDir())
	require.NotEmpty(t, want)
	require.Equal(t, want, schema(seeded))
}

// Per-process-and-per-test root: t.TempDir() is unique per test (and per
// call within one test: TestX, TestX/001, ...), so parallel worktree
// processes running the same test no longer share — and delete — each
// other's /tmp/rush-test/<TestName>. The name is not repeated in the path:
// TempDir already carries it, and a doubled name can pass MAX_PATH on Windows.
func testEnv(t *testing.T) fakeEnv {
	workingDir := filepath.Join(t.TempDir(), "rush-test")
	os.RemoveAll(workingDir)

	err := os.MkdirAll(workingDir, 0o755)
	require.NoError(t, err)

	// Canonicalize once, now that the directory genuinely exists: /tmp
	// is a symlink to /private/tmp on macOS (some Windows runners
	// junction the temp drive too), so the raw spelling and the
	// resolved spelling are two different namespaces. Real fs_* reads
	// resolve paths through EvalSymlinks (resolveScopedPath), so a
	// FolderScope built from the raw form denies them on affected
	// runners (CI run 33801298148). Hand every caller an
	// already-canonical workingDir so no per-caller fixup is needed.
	canonical, err := filepath.EvalSymlinks(workingDir)
	require.NoError(t, err)
	workingDir = canonical

	dbDir := t.TempDir()
	seedTestDB(t, dbDir)
	conn, err := db.Connect(t.Context(), dbDir)
	require.NoError(t, err)

	// Many fixtures seed notices/batch rows under the literal id "session";
	// the single-store schema's FKs anchor them on sessions (id).
	ensureFixtureSession(t, conn, "session")

	q := db.New(conn)
	sessions := session.NewService(q, conn)
	messages := message.NewService(q)

	permissions := permission.NewPermissionService(t.Context(), workingDir, true, []string{}, q)
	history := history.NewService(q, conn)
	filetrackerService := filetracker.NewService(q)

	cleanupSafe := &atomic.Bool{}
	cleanupSafe.Store(true)
	t.Cleanup(func() {
		// Connect pools connections by absolute path with a refCount (see
		// internal/db/connect.go) — conn.Close() bypasses that bookkeeping
		// entirely, leaking the pool's map entry (and, worse, leaving its
		// connectionOpener goroutine reachable from a stale, never-emptied
		// entry) for the life of the test binary. db.Release is the
		// contractually correct counterpart to db.Connect.
		if !cleanupSafe.Load() {
			t.Error("Skipping database release because a test pump has not joined")
			return
		}
		_ = db.Release(dbDir)
		os.RemoveAll(workingDir)
	})

	return fakeEnv{
		workingDir:  workingDir,
		sessions:    sessions,
		messages:    messages,
		permissions: permissions,
		history:     history,
		filetracker: &filetrackerService,
		conn:        conn,
		dbDir:       dbDir,
		cleanup:     t.Cleanup,
		cleanupSafe: cleanupSafe,
	}
}

// Two testEnv calls, even for the same test name, must get distinct
// working directories so parallel processes (lane worktrees) can no
// longer delete each other's dirs, and removing one must not remove the
// other. A subtest also proves the cleanup registered by testEnv
// removes the environment's dir when the test finishes (no leaks).
func TestTestEnvWorkingDirUniqueAndCleaned(t *testing.T) {
	var dir1, dir2 string
	t.Run("create", func(t *testing.T) {
		// Leak check. Note: this stat alone cannot catch a skipped
		// os.RemoveAll in testEnv's cleanup, because the t.TempDir root
		// (which contains workingDir) is torn down before any user
		// cleanup runs. What DOES catch cleanup skips is the TempDir
		// teardown itself: a cleanup that skips db.Release leaves
		// rush.db open, and the TempDir RemoveAll then fails loudly
		// (on Windows: "file is in use"). Registered before testEnv so
		// it still runs for any leak the TempDir teardown misses.
		t.Cleanup(func() {
			_, err := os.Stat(dir2)
			require.True(t, os.IsNotExist(err), "testEnv cleanup must remove the working dir, still exists: %s", dir2)
		})
		env1 := testEnv(t)
		env2 := testEnv(t)
		dir1, dir2 = env1.workingDir, env2.workingDir
		require.NotEqual(t, dir1, dir2, "two envs for the same test name must get different working dirs")

		marker := filepath.Join(dir2, "keep.txt")
		require.NoError(t, os.WriteFile(marker, []byte("x"), 0o600))

		// Removing env1's dir must not touch env2's.
		require.NoError(t, os.RemoveAll(dir1))
		_, err := os.Stat(marker)
		require.NoError(t, err, "cleaning one env must not remove the other")
	})
	require.NotEmpty(t, dir1)
}

func testSessionAgent(env fakeEnv, smart, fast fantasy.LanguageModel, systemPrompt string, tools ...fantasy.AgentTool) SessionAgent {
	smartModel := Model{
		Model: smart,
		CatwalkCfg: catwalk.Model{
			ContextWindow:    200000,
			DefaultMaxTokens: 10000,
		},
	}
	fastModel := Model{
		Model: fast,
		CatwalkCfg: catwalk.Model{
			ContextWindow:    200000,
			DefaultMaxTokens: 10000,
		},
	}
	agent := NewSessionAgent(SessionAgentOptions{
		SmartModel:   smartModel,
		FastModel:    fastModel,
		SystemPrompt: systemPrompt,
		IsYolo:       true,
		Sessions:     env.sessions,
		Messages:     env.messages,
		Tools:        tools,
	})
	// Registered after testEnv's cleanup, so (LIFO) it runs first.
	if sa, ok := agent.(*sessionAgent); ok && env.cleanup != nil {
		env.cleanup(sa.runWg.Wait)
	}
	return agent
}

func coderAgent(r *vcr.Recorder, env fakeEnv, smart, fast fantasy.LanguageModel) (SessionAgent, error) {
	fixedTime := func() time.Time {
		t, _ := time.Parse("1/2/2006", "1/1/2025")
		return t
	}
	prompt, err := prompt.CoderPrompt(
		prompt.WithTimeFunc(fixedTime),
		prompt.WithPlatform("linux"),
		prompt.WithWorkingDir(filepath.ToSlash(env.workingDir)),
	)
	if err != nil {
		return nil, err
	}
	cfg, err := config.Init(env.workingDir, "", false)
	if err != nil {
		return nil, err
	}

	// NOTE(@andreynering): Set a fixed config to ensure cassettes match
	// independently of user config on `$HOME/.config/rush/rush.json`.
	cfg.Config().Options.Attribution = &config.Attribution{
		TrailerStyle:  "co-authored-by",
		GeneratedWith: true,
	}

	// Clear some fields to avoid issues with VCR cassette matching.
	cfg.Config().Options.SkillsPaths = nil
	cfg.Config().Options.DisabledSkills = []string{"rush-config"}
	cfg.Config().Options.ContextPaths = nil
	cfg.Config().Options.GlobalContextPaths = nil

	systemPrompt, err := prompt.Build(context.TODO(), smart.Provider(), smart.Model(), cfg, cfg.Config(), false)
	if err != nil {
		return nil, err
	}

	// Get the model name for the bash tool
	modelName := smart.Model() // fallback to ID if Name not available
	if model := cfg.Config().GetModel(smart.Provider(), smart.Model()); model != nil {
		modelName = model.Name
	}

	allTools := []fantasy.AgentTool{
		tools.NewBashTool(env.permissions, env.workingDir, cfg.Config().Options.Attribution, modelName, nil),
		tools.NewDownloadTool(env.permissions, env.workingDir, r.GetDefaultClient()),
		tools.NewEditTool(env.permissions, env.history, *env.filetracker, env.workingDir),
		tools.NewMultiEditTool(env.permissions, env.history, *env.filetracker, env.workingDir),
		tools.NewFetchTool(env.permissions, env.workingDir, r.GetDefaultClient()),
		tools.NewGlobTool(env.workingDir),
		tools.NewGrepTool(env.workingDir, cfg.Config().Tools.Grep),
		tools.NewLsTool(env.permissions, env.workingDir, cfg.Config().Tools.Ls),
		tools.NewSourcegraphTool(r.GetDefaultClient()),
		tools.NewViewTool(env.permissions, *env.filetracker, nil, env.workingDir),
		tools.NewWriteTool(env.permissions, env.history, *env.filetracker, env.workingDir),
	}

	return testSessionAgent(env, smart, fast, systemPrompt, allTools...), nil
}

// createSimpleGoProject creates a simple Go project structure in the given directory.
// It creates a go.mod file and a main.go file with a basic hello world program.
func createSimpleGoProject(t *testing.T, dir string) {
	goMod := `module example.com/testproject

go 1.23
`
	err := os.WriteFile(dir+"/go.mod", []byte(goMod), 0o644)
	require.NoError(t, err)

	mainGo := `package main

import "fmt"

func main() {
	fmt.Println("Hello, World!")
}
`
	err = os.WriteFile(dir+"/main.go", []byte(mainGo), 0o644)
	require.NoError(t, err)
}
