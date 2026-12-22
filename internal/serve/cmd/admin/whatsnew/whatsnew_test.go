package whatsnew

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	"github.com/spf13/cobra"
)

func TestMain(m *testing.M) {
	NewWhatsnewCmd()
	cmdtest.Main(m)
}

// isolateGlobal points the global data/config dirs at a temp dir so the
// notice state file never touches the operator's real files.
func isolateGlobal(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", dir)
	t.Setenv("RUSH_GLOBAL_CONFIG", dir)
	t.Setenv("RUSH_GLOBAL_DIR", "")
	t.Setenv("RUSH", "")
	t.Setenv("AGENT", "")
	t.Setenv("AI_AGENT", "")
	return dir
}

func TestParseNotesCurrentSection(t *testing.T) {
	secs := ParseNotes(notesMD)
	if len(secs) == 0 {
		t.Fatal("no sections parsed")
	}
	if secs[0].Version != "0.3.0-alpha.1" {
		t.Fatalf("first section version = %q, want 0.3.0-alpha.1", secs[0].Version)
	}
	if strings.TrimSpace(secs[0].Notes) == "" {
		t.Fatal("0.3.0-alpha.1 section body is empty")
	}
}

func TestNotesBulletsReferenceRealStrings(t *testing.T) {
	secs := ParseNotes(notesMD)
	if len(secs) == 0 || secs[0].Version != "0.3.0-alpha.1" {
		t.Fatal("missing 0.3.0-alpha.1 section")
	}
	for _, needle := range []string{
		"worktree list", "worktree remove", "worktree exec", "worktree prune",
		"--worktree", "--isolated-store", "default_base",
		"worktree merge", "--into", "--dry-run", "--keep-conflicts",
		"--verify", "--verify-rounds", "--verify-lock", "--verify-env", "--verify-timeout",
		"--findings-from", "rush result", "--fail-on-review",
		"sessions status", "--all-stores", "--store", "inject --status",
		"limits show", "--slot-wait", "--wait-quota-reset",
		"tokens create", "--route batch", "api task", "api batch", "answer",
		"--allow-cleartext", "lock run", "rush stop", "delete_files",
	} {
		if !strings.Contains(notesMD, needle) {
			t.Errorf("notes.md missing verified string %q", needle)
		}
	}
}

func TestParseNotesSyntheticOrder(t *testing.T) {
	md := "intro text\n\n## [0.3.0]\n\n- three\n\n## 0.3.0-alpha.1\n\n- two\n\n## 0.2.9\n- one\n"
	secs := ParseNotes(md)
	if len(secs) != 3 {
		t.Fatalf("len sections = %d, want 3", len(secs))
	}
	want := []string{"0.3.0", "0.3.0-alpha.1", "0.2.9"}
	for i, w := range want {
		if secs[i].Version != w {
			t.Errorf("section %d = %q, want %q", i, secs[i].Version, w)
		}
	}
	if strings.TrimSpace(secs[2].Notes) != "- one" {
		t.Errorf("body = %q, want %q", secs[2].Notes, "- one")
	}
}

func TestSemverCompareTable(t *testing.T) {
	cases := []struct {
		a, b string
		want int // compare(a) vs b
	}{
		{"0.3.0-alpha.1", "0.2.0-alpha.19", 1},
		{"0.3.0", "0.3.0-alpha.1", 1},
		{"1.2.3-alpha.2", "1.2.3-alpha.10", -1},
		{"1.2.3", "1.2.3", 0},
		{"1.2.3-alpha", "1.2.3-alpha", 0},
		{"1.2.3-alpha.1", "1.2.3-beta.1", -1},
		{"1.2.3-alpha.1", "1.2.3-alpha.1", 0},
		{"2.0.0", "1.9.9", 1},
	}
	for _, c := range cases {
		a, err := parseSemver(c.a)
		if err != nil {
			t.Fatalf("parse %q: %v", c.a, err)
		}
		b, err := parseSemver(c.b)
		if err != nil {
			t.Fatalf("parse %q: %v", c.b, err)
		}
		if got := compareSemver(a, b); got != c.want {
			t.Errorf("compare(%q, %q) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func TestSemverMalformed(t *testing.T) {
	for _, bad := range []string{"1.2", "1.2.3.4", "v1.2.3", "", "1.x.3", "1.2.3-", "01.2.3", "1.2.3-a..b", "notaversion"} {
		if _, err := parseSemver(bad); err == nil {
			t.Errorf("parseSemver(%q) accepted, want error", bad)
		}
	}
}

func runCapture(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	cmd := NewWhatsnewCmd()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), errOut.String(), err
}

func TestCommandDefaultOutput(t *testing.T) {
	out, _, err := runCapture(t)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if !strings.Contains(out, "## 0.3.0-alpha.1") || !strings.Contains(out, "worktree") {
		t.Errorf("default output missing section/bullets:\n%s", out)
	}
}

func TestCommandSinceSelfPrintsNothing(t *testing.T) {
	out, _, err := runCapture(t, "--since", "0.3.0-alpha.1")
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if strings.TrimSpace(out) != "" {
		t.Errorf("since 0.3.0-alpha.1 stdout = %q, want empty", out)
	}
}

func TestCommandSinceOlderPrintsSection(t *testing.T) {
	out, _, err := runCapture(t, "--since", "0.2.0-alpha.19")
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if !strings.Contains(out, "## 0.3.0-alpha.1") {
		t.Errorf("since 0.2.0-alpha.19 stdout = %q", out)
	}
}

func TestCommandSinceMalformed(t *testing.T) {
	for _, bad := range []string{"1.2", "v1.2.3", "1.x.3", ""} {
		out, _, err := runCapture(t, "--since", bad)
		if err == nil {
			t.Errorf("--since %q: no error", bad)
		}
		if !strings.Contains(err.Error(), bad) && bad != "" {
			t.Errorf("--since %q: error %v does not name the value", bad, err)
		}
		if strings.TrimSpace(out) != "" {
			t.Errorf("--since %q: stdout not empty: %q", bad, out)
		}
	}
}

func TestCommandJSON(t *testing.T) {
	out, _, err := runCapture(t, "--json")
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	var payload struct {
		CurrentVersion string `json:"current_version"`
		Sections       []struct {
			Version string `json:"version"`
		} `json:"sections"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &payload); err != nil {
		t.Fatalf("json decode: %v; raw=%q", err, out)
	}
	if payload.CurrentVersion == "" {
		t.Error("current_version empty")
	}
	if len(payload.Sections) == 0 {
		t.Error("sections empty")
	}
}

func TestCommandJSONWithSince(t *testing.T) {
	out, _, err := runCapture(t, "--json", "--since", "0.2.0-alpha.19")
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	var payload struct {
		Since string `json:"since"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &payload); err != nil {
		t.Fatalf("json decode: %v", err)
	}
	if payload.Since != "0.2.0-alpha.19" {
		t.Errorf("since = %q", payload.Since)
	}
}

func TestCommandPositionalRejected(t *testing.T) {
	out, _, err := runCapture(t, "extra")
	if err == nil {
		t.Fatal("positional arg accepted")
	}
	if strings.TrimSpace(out) != "" {
		t.Errorf("stdout not empty: %q", out)
	}
}

func writeState(t *testing.T, dir, version string) string {
	t.Helper()
	path := filepath.Join(dir, StateFileName)
	if version != "" {
		if err := os.WriteFile(path, []byte(version+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func noticeRun(t *testing.T, dir string) (*cobra.Command, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	cmd := &cobra.Command{Use: "noop", RunE: func(*cobra.Command, []string) error { return nil }}
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	maybeNotice(cmd, nil, os.Getenv, filepath.Join(dir, StateFileName),
		os.MkdirAll, os.WriteFile, os.ReadFile)
	return cmd, &out, &errOut
}

func TestNoticeUpdated(t *testing.T) {
	dir := isolateGlobal(t)
	writeState(t, dir, "0.2.0-alpha.19")
	current := CurrentVersion()
	_, out, errOut := noticeRun(t, dir)
	if out.String() != "" {
		t.Errorf("stdout = %q, want empty", out.String())
	}
	want := "rush was updated to " + current + ", see `rush whatsnew`\n"
	if errOut.String() != want {
		t.Errorf("stderr = %q, want %q", errOut.String(), want)
	}
	b, _ := os.ReadFile(filepath.Join(dir, StateFileName))
	if strings.TrimSpace(string(b)) != current {
		t.Errorf("state = %q, want %q", string(b), current)
	}
	// Second call: quiet.
	_, out2, errOut2 := noticeRun(t, dir)
	if out2.String() != "" || errOut2.String() != "" {
		t.Errorf("second call stdout=%q stderr=%q, want empty", out2.String(), errOut2.String())
	}
}

func TestNoticeSameVersionQuiet(t *testing.T) {
	dir := isolateGlobal(t)
	writeState(t, dir, CurrentVersion())
	_, out, errOut := noticeRun(t, dir)
	if out.String() != "" || errOut.String() != "" {
		t.Errorf("stdout=%q stderr=%q, want empty", out.String(), errOut.String())
	}
}

func TestNoticeAbsentStateSilentInit(t *testing.T) {
	dir := isolateGlobal(t)
	path := writeState(t, dir, "")
	_, out, errOut := noticeRun(t, dir)
	if out.String() != "" || errOut.String() != "" {
		t.Errorf("stdout=%q stderr=%q, want empty", out.String(), errOut.String())
	}
	b, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(b)) != CurrentVersion() {
		t.Errorf("state after init = %q err=%v", string(b), err)
	}
}

func TestNoticeAgentEnvSuppressed(t *testing.T) {
	for _, kv := range []struct{ k, v string }{{"RUSH", "1"}, {"AGENT", "rush"}, {"AI_AGENT", "rush"}} {
		dir := isolateGlobal(t)
		t.Setenv(kv.k, kv.v)
		writeState(t, dir, "0.2.0-alpha.19")
		_, out, errOut := noticeRun(t, dir)
		if out.String() != "" || errOut.String() != "" {
			t.Errorf("%s=%s: stdout=%q stderr=%q, want empty", kv.k, kv.v, out.String(), errOut.String())
		}
		b, _ := os.ReadFile(filepath.Join(dir, StateFileName))
		if strings.TrimSpace(string(b)) != "0.2.0-alpha.19" {
			t.Errorf("%s=%s: state rewritten to %q", kv.k, kv.v, string(b))
		}
	}
}

func TestNoticeJSONArgSuppressed(t *testing.T) {
	dir := isolateGlobal(t)
	writeState(t, dir, "0.2.0-alpha.19")
	cmd := &cobra.Command{Use: "noop", RunE: func(*cobra.Command, []string) error { return nil }}
	cmd.Flags().Bool("json", false, "")
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	maybeNotice(cmd, []string{"--json"}, func(string) string { return "" },
		filepath.Join(dir, StateFileName), os.MkdirAll, os.WriteFile, os.ReadFile)
	if out.String() != "" || errOut.String() != "" {
		t.Errorf("stdout=%q stderr=%q, want empty", out.String(), errOut.String())
	}
	b, _ := os.ReadFile(filepath.Join(dir, StateFileName))
	if strings.TrimSpace(string(b)) != "0.2.0-alpha.19" {
		t.Errorf("state rewritten to %q", string(b))
	}
}

func TestNoticeWhatsnewCmdSuppressed(t *testing.T) {
	dir := isolateGlobal(t)
	writeState(t, dir, "0.2.0-alpha.19")
	cmd := NewWhatsnewCmd()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	maybeNotice(cmd, nil, func(string) string { return "" },
		filepath.Join(dir, StateFileName), os.MkdirAll, os.WriteFile, os.ReadFile)
	if errOut.String() != "" {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}
}

func TestNoticeUnwritableStateDoesNotPanic(t *testing.T) {
	isolateGlobal(t)
	// State path below a regular file: mkdir/write fail; notice must not fail.
	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := &cobra.Command{Use: "noop", RunE: func(*cobra.Command, []string) error { return nil }}
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	maybeNotice(cmd, nil, func(string) string { return "" },
		filepath.Join(blocker, "sub", StateFileName), os.MkdirAll, os.WriteFile, os.ReadFile)
	_ = out.String()
	_ = errOut.String()
}

func TestRegisterChainsAndAdds(t *testing.T) {
	dir := isolateGlobal(t)
	writeState(t, dir, "0.2.0-alpha.19")
	sentinel := false
	root := &cobra.Command{
		Use:               "root",
		PersistentPreRunE: func(*cobra.Command, []string) error { sentinel = true; return nil },
	}
	child := &cobra.Command{Use: "child", RunE: func(*cobra.Command, []string) error { return nil }}
	root.AddCommand(child)
	Register(root)
	var out, errOut bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs([]string{"child"})
	if err := root.Execute(); err != nil {
		t.Fatalf("execute child: %v", err)
	}
	if !sentinel {
		t.Error("sentinel PersistentPreRunE did not run")
	}
	want := "rush was updated to " + CurrentVersion() + ", see `rush whatsnew`\n"
	if errOut.String() != want {
		t.Errorf("stderr = %q, want %q", errOut.String(), want)
	}
	if root.PersistentPreRunE == nil {
		t.Fatal("PersistentPreRunE cleared")
	}
	for _, c := range root.Commands() {
		t.Logf("child: %q", c.Name())
	}
	if c, _, err := root.Find([]string{"whatsnew"}); err != nil || c.Name() != "whatsnew" {
		t.Errorf("whatsnew not registered: %v %v", c.Name(), err)
	}
}
