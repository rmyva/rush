// Fork-only tests for `rush result` staleness detection and
// --reconstruct (result_reconstruct.go). Revert-check comments state
// which product change each test catches. All tests use real git
// repositories under t.TempDir() and a real seeded session store; no
// sleeps, everything under t.Parallel().

package reports

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/db/storepath"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// fixtures
// ---------------------------------------------------------------------------

const (
	stampFuture = "20990102T030405.000000000Z"
	stampPast   = "20000102T030405.000000000Z"
)

// newResultHarnessStreams is newResultHarness with an stderr buffer: the
// --json STALE line goes to stderr, so tests must observe both streams.
func newResultHarnessStreams(t *testing.T) (*cobra.Command, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	cmd, buf := newResultHarness(t)
	var ebuf bytes.Buffer
	cmd.SetErr(&ebuf)
	return cmd, buf, &ebuf
}

// reconstructGitRun runs one git command in dir, failing the test on error.
func reconstructGitRun(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := platform.Command(context.Background(), "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
	var out strings.Builder
	cmd.Stdout = &out
	cmd.Stderr = &out
	require.NoError(t, cmd.Run(), "git %v: %s", args, out.String())
}

// reconstructInitGitRepo creates a committed repo with a dirty worktree
// covering all four change statuses, and returns its path.
func reconstructInitGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	reconstructGitRun(t, dir, "init", "--initial-branch=main")
	reconstructGitRun(t, dir, "config", "user.email", "test@example.com")
	reconstructGitRun(t, dir, "config", "user.name", "Test")
	write := func(name, body string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644))
	}
	write("edit.txt", "one\n")
	write("delete.txt", "bye\n")
	write("rename_old.txt", "moving\n")
	reconstructGitRun(t, dir, "add", ".")
	reconstructGitRun(t, dir, "commit", "-m", "initial")
	write("edit.txt", "two\n")
	write("new.txt", "fresh\n")
	require.NoError(t, os.Remove(filepath.Join(dir, "delete.txt")))
	reconstructGitRun(t, dir, "mv", "rename_old.txt", "rename_new.txt")
	return dir
}

// reconstructSeedStore creates a migrated store at dataDir with a top-level
// session bound to workspace and a child session whose newer assistant text
// must never be reported. Returns the root session id.
func reconstructSeedStore(t *testing.T, dataDir, workspace string) string {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	q := db.New(conn)
	root, err := q.CreateSession(ctx, db.CreateSessionParams{
		ID:               "root-sess",
		Title:            "root",
		PromptTokens:     1000,
		CompletionTokens: 234,
		Cost:             0.5,
		WorkspaceRoot:    workspace,
		GitBranch:        "main",
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "m-root-user", SessionID: root.ID, Role: "user",
		Parts: `[{"type":"text","data":{"text":"please do the thing"}}]`,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "m-root-old", SessionID: root.ID, Role: "assistant",
		Parts: `[{"type":"text","data":{"text":"old root answer"}}]`,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "m-root-final", SessionID: root.ID, Role: "assistant",
		Parts: `[{"type":"text","data":{"text":"ROOT FINAL TEXT"}},{"type":"text","data":{"text":"second paragraph"}}]`,
	})
	require.NoError(t, err)

	child, err := q.CreateSession(ctx, db.CreateSessionParams{
		ID: "child-sess", Title: "child",
		ParentSessionID: sql.NullString{String: "root-sess", Valid: true},
		WorkspaceRoot:   workspace,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "m-child", SessionID: child.ID, Role: "assistant",
		Parts: `[{"type":"text","data":{"text":"CHILD TEXT MUST NOT APPEAR"}}]`,
	})
	require.NoError(t, err)
	require.NoError(t, db.ReleaseAll(dataDir))
	return root.ID
}

// newReconstructResultCmd is newResultHarness plus the root command's
// persistent --data-dir flag that reconstruction resolves the store through.
func newReconstructResultCmd(t *testing.T) (*cobra.Command, *bytes.Buffer) {
	t.Helper()
	cmd, buf := newResultHarness(t)
	cmd.Flags().String("data-dir", "", "store data directory")
	return cmd, buf
}

// fingerprintDir returns a stable digest of every file under dir.
func fingerprintDir(t *testing.T, dir string) string {
	t.Helper()
	var names []string
	require.NoError(t, filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			names = append(names, p)
		}
		return nil
	}))
	sort.Strings(names)
	h := sha256.New()
	for _, n := range names {
		b, err := os.ReadFile(n)
		require.NoError(t, err)
		fmt.Fprintf(h, "%s:%x;", n, sha256.Sum256(b))
	}
	return string(h.Sum(nil))
}

// ---------------------------------------------------------------------------
// stale detection
// ---------------------------------------------------------------------------

// Revert-check: dropping stale detection (mutant a) makes this fail.
func TestResultStaleArchiveOnlyShown(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	archive := filepath.Join(dir, "s9."+stampFuture+".out")
	require.NoError(t, os.WriteFile(archive, []byte(`{"exit_reason":"stop","final_text":"archived answer"}`), 0o644))

	cmd, buf := newResultHarness(t)
	cmd.SetArgs([]string{archive})
	require.NoError(t, cmd.Execute())
	out := buf.String()
	assert.Contains(t, out, "STALE:")
	assert.Contains(t, out, "archived attempt")
	assert.Contains(t, out, "exit reason: stop")

	// --field exposes the JSON key "stale" only when true.
	cmd2, buf2 := newResultHarness(t)
	cmd2.SetArgs([]string{archive, "--field", "stale"})
	require.NoError(t, cmd2.Execute())
	assert.Equal(t, "true\n", buf2.String())
}

// Revert-check: dropping the mtime-vs-newest-archive comparison (mutant a)
// makes this fail.
func TestResultStaleLatestOlderThanArchive(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	latest := filepath.Join(dir, "s1.out")
	require.NoError(t, os.WriteFile(latest, []byte(`{"exit_reason":"end_turn","final_text":"stale latest"}`), 0o644))
	arch := filepath.Join(dir, "s1."+stampFuture+".out")
	require.NoError(t, os.WriteFile(arch, []byte(`{"exit_reason":"stop"}`), 0o644))

	cmd, buf := newResultHarness(t)
	cmd.SetArgs([]string{latest})
	require.NoError(t, cmd.Execute())
	out := buf.String()
	assert.Contains(t, out, "STALE:")
	assert.Contains(t, out, stampFuture)
	assert.Contains(t, out, "exit reason: end_turn", "the newest attempt's content is still shown")
}

// Revert-check: always setting stale (mutant b) makes this fail.
func TestResultFreshEnvelopeNoStale(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	latest := filepath.Join(dir, "s2.out")
	require.NoError(t, os.WriteFile(latest, []byte(`{"exit_reason":"stop","final_text":"fresh"}`), 0o644))

	cmd, buf := newResultHarness(t)
	cmd.SetArgs([]string{latest})
	require.NoError(t, cmd.Execute())
	assert.NotContains(t, buf.String(), "STALE")

	cmd2, _ := newResultHarness(t)
	cmd2.SetArgs([]string{latest, "--field", "stale"})
	err := cmd2.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found in envelope", "stale is absent (omitempty) on a fresh envelope")
}

// Revert-check: the mutant "stale whenever any archive exists" makes the
// NotContains assertions here fail — a FRESH latest envelope WITH an older
// archive present (the normal state after a second completed run) must NOT
// be stale, because the latest envelope's mtime postdates the archive stamp.
func TestResultFreshLatestWithOlderArchiveNotStale(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "s3."+stampPast+".out"),
		[]byte(`{"exit_reason":"stop","final_text":"previous answer"}`), 0o644))
	latest := filepath.Join(dir, "s3.out")
	raw := []byte(`{"exit_reason":"end_turn","final_text":"","last_text":"model words"}`)
	require.NoError(t, os.WriteFile(latest, raw, 0o644))

	cmd, buf, ebuf := newResultHarnessStreams(t)
	cmd.SetArgs([]string{latest})
	require.NoError(t, cmd.Execute())
	assert.NotContains(t, buf.String(), "STALE", "fresh latest with an older archive is not stale")
	assert.Empty(t, ebuf.String(), "text mode prints no STALE line when fresh")
	assert.Contains(t, buf.String(), "last text:", "text output shows last_text")
	assert.Contains(t, buf.String(), "model words")

	cmd2, _ := newResultHarness(t)
	cmd2.SetArgs([]string{latest, "--field", "stale"})
	err := cmd2.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found in envelope")
}

// Revert-check: re-routing the --json STALE line to stdout (mutant) breaks
// the byte-exact golden comparison here; dropping the stderr line entirely
// breaks the Contains.
func TestResultStaleJSONStderrKeepsStdoutByteExact(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	latest := filepath.Join(dir, "s4.out")
	raw := []byte(`{"exit_reason":"end_turn","final_text":"json stale"}`)
	require.NoError(t, os.WriteFile(latest, raw, 0o644))
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "s4."+stampFuture+".out"), []byte(`{"exit_reason":"stop"}`), 0o644))

	cmd, buf, ebuf := newResultHarnessStreams(t)
	cmd.SetArgs([]string{latest, "--json"})
	require.NoError(t, cmd.Execute())
	assert.Equal(t, string(raw), buf.String(), "--json stdout must stay byte-exact when stale")
	assert.Contains(t, ebuf.String(), "STALE:")
	assert.Contains(t, ebuf.String(), "archived attempt")
	assert.Contains(t, ebuf.String(), stampFuture)

	// Fresh envelope in its own directory: no stderr line at all.
	freshDir := t.TempDir()
	fresh := filepath.Join(freshDir, "s4.out")
	require.NoError(t, os.WriteFile(fresh, raw, 0o644))
	cmd2, buf2, ebuf2 := newResultHarnessStreams(t)
	cmd2.SetArgs([]string{fresh, "--json"})
	require.NoError(t, cmd2.Execute())
	assert.Equal(t, string(raw), buf2.String())
	assert.Empty(t, ebuf2.String(), "fresh envelope prints no STALE line on stderr")
}

// Writer-to-reader: the reader is tested against the documented
// --worktree writer contract (run_worktree.go): an empty-stdout attempt
// synthesizes {"exit_reason","exit_code","stderr_tail","session_id",
// "synthesized"} as the latest envelope and archives the previous one.
func TestResultTextShowsSynthesizedEnvelopeAndArchivedPrevious(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	prev := `{"exit_reason":"end_turn","final_text":"previous answer"}`
	require.NoError(t, os.WriteFile(
		filepath.Join(dir, "w1."+stampPast+".out"), []byte(prev), 0o644))
	synth := `{"exit_reason":"no_output","exit_code":1,"stderr_tail":"boom line","session_id":"w1","synthesized":true}`
	latest := filepath.Join(dir, "w1.out")
	require.NoError(t, os.WriteFile(latest, []byte(synth), 0o644))

	cmd, buf, ebuf := newResultHarnessStreams(t)
	cmd.SetArgs([]string{latest})
	require.NoError(t, cmd.Execute())
	assert.Empty(t, ebuf.String(), "the synthesized latest is fresh (its mtime postdates the archive stamp)")
	out := buf.String()
	assert.Contains(t, out, "exit reason: no_output")
	assert.Contains(t, out, "synthesized: true")
	assert.Contains(t, out, "stderr tail:")
	assert.Contains(t, out, "boom line")

	// The previous (real) envelope is listed as archived by --history.
	var hb bytes.Buffer
	require.NoError(t, writeResultHistoryFromDir(&hb, dir, "w1"))
	assert.Contains(t, hb.String(), stampPast)
	assert.Contains(t, hb.String(), "exit_reason=end_turn")
}

// ---------------------------------------------------------------------------
// --reconstruct
// ---------------------------------------------------------------------------

func newReconstructTest(t *testing.T) (workspace, dataDir string) {
	t.Helper()
	workspace = reconstructInitGitRepo(t)
	dataDir = t.TempDir()
	reconstructSeedStore(t, dataDir, workspace)
	return workspace, dataDir
}

// Revert-check: any loss of store/worktree reconstruction (mutant a of
// reconstruct) makes the assertions below fail.
func TestResultReconstructBuildsEnvelope(t *testing.T) {
	t.Parallel()
	workspace, dataDir := newReconstructTest(t)

	cmd, buf := newReconstructResultCmd(t)
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	cmd.SetArgs([]string{"root-sess", "--reconstruct"})
	require.NoError(t, cmd.Execute())
	out := buf.String()

	assert.Contains(t, out, "session: root-sess")
	assert.Contains(t, out, "reconstructed: true")
	assert.Contains(t, out, "exit reason: unknown (driver gone)")
	assert.Contains(t, out, "ROOT FINAL TEXT")
	assert.Contains(t, out, "second paragraph", "all text parts of the newest assistant message")
	assert.Contains(t, out, "usage: 1234 tokens")
	// Top-level only, NEVER a child's text (mutant d).
	assert.NotContains(t, out, "CHILD TEXT")
	assert.NotContains(t, out, "old root answer")
	assert.Contains(t, out, "changed files:")
	assert.Contains(t, out, "- modified edit.txt")
	assert.Contains(t, out, "- added new.txt")
	assert.Contains(t, out, "- deleted delete.txt")
	assert.Contains(t, out, "- renamed rename_new.txt (from rename_old.txt)")

	cmd2, buf2 := newReconstructResultCmd(t)
	require.NoError(t, cmd2.Flags().Set("data-dir", dataDir))
	cmd2.SetArgs([]string{"root-sess", "--reconstruct", "--json"})
	require.NoError(t, cmd2.Execute())
	var m map[string]any
	require.NoError(t, json.Unmarshal(buf2.Bytes(), &m))
	assert.Equal(t, true, m["reconstructed"])
	assert.Equal(t, "unknown", m["exit_reason"], "exit_reason is stated as unknown, never guessed")
	assert.Contains(t, m["last_text"], "ROOT FINAL TEXT")
	usage, ok := m["usage"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, float64(1234), usage["total_tokens"])
	assert.NotContains(t, fmt.Sprint(m["last_text"]), "CHILD TEXT")
	_ = workspace
}

// Revert-check: reconstruction following a child session's text (mutant d)
// makes the NotContains above and this test fail.
func TestResultReconstructOnChildResolvesTopLevelText(t *testing.T) {
	t.Parallel()
	_, dataDir := newReconstructTest(t)

	cmd, buf := newReconstructResultCmd(t)
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	cmd.SetArgs([]string{"child-sess", "--reconstruct"})
	require.NoError(t, cmd.Execute())
	out := buf.String()
	assert.Contains(t, out, "session: child-sess")
	assert.Contains(t, out, "ROOT FINAL TEXT")
	assert.NotContains(t, out, "CHILD TEXT")
}

// Revert-check: reconstruction writing to the store or the worktree (mutant
// c) makes this fingerprint comparison fail.
func TestResultReconstructWritesNothing(t *testing.T) {
	t.Parallel()
	workspace, dataDir := newReconstructTest(t)

	beforeStore := fingerprintDir(t, dataDir)
	reconstructGitRun(t, workspace, "status", "--porcelain=v1") // warm any caches
	beforeWorktree := fingerprintDir(t, workspace)
	wtStatus := func() string {
		var b strings.Builder
		cmd := platform.Command(context.Background(), "git", "-c", "core.quotepath=off", "status", "--porcelain=v1")
		cmd.Dir = workspace
		cmd.Env = append(os.Environ(), "GIT_OPTIONAL_LOCKS=0")
		cmd.Stdout = &b
		require.NoError(t, cmd.Run())
		return b.String()
	}
	statusBefore := wtStatus()

	cmd, buf := newReconstructResultCmd(t)
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	cmd.SetArgs([]string{"root-sess", "--reconstruct"})
	require.NoError(t, cmd.Execute())
	require.Contains(t, buf.String(), "reconstructed: true")

	assert.Equal(t, beforeStore, fingerprintDir(t, dataDir), "store files changed during --reconstruct")
	assert.Equal(t, statusBefore, wtStatus(), "worktree status changed during --reconstruct")
	assert.Equal(t, beforeWorktree, fingerprintDir(t, workspace), "worktree files changed during --reconstruct")
}

// Revert-check: the 4000-char cap on last_text.
func TestResultReconstructTruncatesLongLastText(t *testing.T) {
	t.Parallel()
	workspace := reconstructInitGitRepo(t)
	dataDir := t.TempDir()
	ctx := context.Background()
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{
		ID: "long-sess", WorkspaceRoot: workspace,
	})
	require.NoError(t, err)
	long := strings.Repeat("x", 5000)
	parts, err := json.Marshal([]map[string]any{{"type": "text", "data": map[string]any{"text": long}}})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "m-long", SessionID: "long-sess", Role: "assistant", Parts: string(parts),
	})
	require.NoError(t, err)
	require.NoError(t, db.ReleaseAll(dataDir))

	cmd, buf := newReconstructResultCmd(t)
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	cmd.SetArgs([]string{"long-sess", "--reconstruct"})
	require.NoError(t, cmd.Execute())
	out := buf.String()
	assert.Contains(t, out, strings.Repeat("x", 4000))
	assert.NotContains(t, out, strings.Repeat("x", 4001))
	assert.Contains(t, out, "last text truncated at 4000 characters")
}

// Revert-check: reconstruction without a store states plainly what is
// missing instead of guessing.
func TestResultReconstructMissingSessionStatesFacts(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	_ = reconstructInitGitRepo(t) // unrelated workspace

	cmd, buf := newReconstructResultCmd(t)
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	cmd.SetArgs([]string{"ghost-sess", "--reconstruct"})
	require.NoError(t, cmd.Execute())
	out := buf.String()
	assert.Contains(t, out, "exit reason: unknown (driver gone)")
	assert.Contains(t, out, "session row: not found")
	assert.Contains(t, out, "changed_files: unavailable")
	assert.NotContains(t, out, "last text:")
}

// --history must still list archives (no regression).
func TestResultHistoryStillListsArchivesAfterStaleWork(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "h1."+stampFuture+".out"), []byte(`{"exit_reason":"stop","review_verdict":"pass"}`), 0o644))
	var buf bytes.Buffer
	require.NoError(t, writeResultHistoryFromDir(&buf, dir, "h1"))
	assert.Equal(t, stampFuture+"\texit_reason=stop\treview_verdict=pass\n", buf.String())
}

// storeFileFingerprints digests size, mtime and content hash of the store's
// .db/.db-wal/.db-shm set (missing files recorded as absent).
func storeFileFingerprints(t *testing.T, dataDir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		p := storepath.ActivePath(dataDir) + suffix
		st, err := os.Stat(p)
		if err != nil {
			out[suffix] = "absent"
			continue
		}
		b, err := os.ReadFile(p)
		require.NoError(t, err)
		out[suffix] = fmt.Sprintf("size=%d;mtime=%d;hash=%x", st.Size(), st.ModTime().UnixNano(), sha256.Sum256(b))
	}
	return out
}

// Revert-check: --reconstruct must leave a HOT store (open writer handle,
// live WAL, no checkpoint) untouched — exactly what a hard kill leaves
// behind. The durable data (.db/.db-wal) must be identical in size, mtime
// and content; the -shm shared-memory index may differ in CONTENT only
// (SQLite rebuilds per-connection reader slots on every open — not a
// checkpoint or a durable write). Any forced checkpoint, WAL reset or file
// creation on the read path makes this fail.
func TestResultReconstructLeavesHotStoreUntouched(t *testing.T) {
	t.Parallel()
	workspace := reconstructInitGitRepo(t)
	dataDir := t.TempDir()
	ctx := context.Background()
	// Open a writer handle and KEEP it open: the store stays hot (WAL not
	// checkpointed), mimicking what a hard kill leaves.
	conn, err := db.Connect(ctx, dataDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.ReleaseAll(dataDir) }) // Windows: no leaked handle at TempDir cleanup.
	defer conn.Close()
	q := db.New(conn)
	_, err = q.CreateSession(ctx, db.CreateSessionParams{
		ID: "hot-sess", Title: "hot",
		PromptTokens:     11,
		CompletionTokens: 7,
		Cost:             0.01,
		WorkspaceRoot:    workspace,
	})
	require.NoError(t, err)
	_, err = q.CreateMessage(ctx, db.CreateMessageParams{
		ID: "m-hot", SessionID: "hot-sess", Role: "assistant",
		Parts: `[{"type":"text","data":{"text":"hot store answer"}}]`,
	})
	require.NoError(t, err)
	// Deliberately NO db.ReleaseAll / conn.Close before reconstruct.

	before := storeFileFingerprints(t, dataDir)

	cmd, buf := newReconstructResultCmd(t)
	require.NoError(t, cmd.Flags().Set("data-dir", dataDir))
	cmd.SetArgs([]string{"hot-sess", "--reconstruct"})
	require.NoError(t, cmd.Execute())
	assert.Contains(t, buf.String(), "reconstructed: true")
	assert.Contains(t, buf.String(), "hot store answer")

	// Sanity: the store must actually be HOT — a live WAL must exist.
	require.Contains(t, before["-wal"], "size=", "store is not hot: no WAL file")

	after := storeFileFingerprints(t, dataDir)
	// The durable data (.db, .db-wal) must be untouched down to the byte and
	// the mtime. The one documented exception is the -shm shared-memory
	// INDEX: SQLite rebuilds its per-connection reader slots in shm on every
	// new connection, so a read-only open may change shm CONTENT (observed)
	// — but never its size or mtime, and never a checkpoint, WAL reset, or
	// .db write. Assert size+mtime for shm, full fingerprint for the rest.
	for _, suffix := range []string{"", "-wal"} {
		assert.Equal(t, before[suffix], after[suffix],
			"--reconstruct changed the durable store file %q (size, mtime or content)",
			storepath.ActivePath(dataDir)+suffix)
	}
	assert.Equal(t, strings.Split(before["-shm"], ";hash=")[0],
		strings.Split(after["-shm"], ";hash=")[0],
		"--reconstruct changed the -shm shared-memory index's size or mtime")
	assert.Equal(t, before["-shm"] != "absent", after["-shm"] != "absent", "-shm file set changed")
}
