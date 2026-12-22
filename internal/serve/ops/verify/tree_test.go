package verify

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
	static "github.com/PHPCraftdream/rush/internal/serve/ops/verify/static"
)

func treeFixture(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, ".githooks"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, contents := range map[string]string{"dir_entries_allowlist.txt": "space dir 0\n", "dir_files_allowlist.txt": "space dir 3\n"} {
		if err := os.WriteFile(filepath.Join(root, ".githooks", name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	files := map[string]string{
		"space dir/a.go":                    "package p\nlast",
		"space dir/a_test.go":               "package p\n",
		"space dir/b.ts":                    "let x=1\n",
		"space dir/generated.ts":            "// Code generated; DO NOT EDIT.\n",
		"space dir/child/only_test_test.go": "package p\n",
	}
	for p, s := range files {
		writeTreeFile(t, root, p, s)
	}
	for _, args := range [][]string{{"git", "init", "-q"}, {"git", "add", "-A"}} {
		c := platform.Command(context.Background(), args[0], args[1:]...)
		c.Dir = root
		if b, e := c.CombinedOutput(); e != nil {
			t.Fatalf("%v: %s %v", args, b, e)
		}
	}
	return root
}

func writeTreeFile(t *testing.T, root, path, text string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestTreeTrackedNotWalked(t *testing.T) {
	root := treeFixture(t)
	if err := os.WriteFile(filepath.Join(root, "space dir", "untracked.go"), []byte("package p\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tree, err := RunTree(context.Background(), filepath.Join(root, "space dir"))
	if err != nil {
		t.Fatal(err)
	}
	if tree.Sources.Current != 2 || tree.Files.Current != 3 {
		t.Fatalf("tracked counts: sources=%d files=%d", tree.Sources.Current, tree.Files.Current)
	}
	if tree.ChildCodeDirectories.Current != 1 {
		t.Fatalf("test-only child omitted: %+v", tree.ChildCodeDirectories)
	}
	if tree.Untracked == "" {
		t.Fatal("untracked-file caveat missing")
	}
	if tree.Membership != "git ls-files index" {
		t.Fatalf("membership not identified: %q", tree.Membership)
	}
}

func TestTreeRatchetParity(t *testing.T) {
	root := treeFixture(t)
	writeTreeFile(t, root, "space dir/late.ts", strings.Repeat("\n", 10)+"// DO NOT EDIT\n")
	c := platform.Command(context.Background(), "git", "add", "-A")
	c.Dir = root
	if b, e := c.CombinedOutput(); e != nil {
		t.Fatalf("git add: %s %v", b, e)
	}
	tree, err := RunTree(context.Background(), filepath.Join(root, "space dir"))
	if err != nil {
		t.Fatal(err)
	}
	if tree.Sources.Current != 3 || tree.Files.Current != 4 {
		t.Fatalf("generated marker line 11 counted: %+v %+v", tree.Sources, tree.Files)
	}
	found := false
	for _, f := range tree.FilesByLineCount {
		if strings.HasSuffix(f.Path, "generated.ts") {
			found = true
			if f.Lines != 1 {
				t.Fatalf("line count=%d", f.Lines)
			}
		}
	}
	if !found {
		t.Fatal("generated tracked file omitted from line inventory")
	}
	if tree.PlanningLineLimit != 880 || tree.EntryState == "" || tree.FileState == "" {
		t.Fatalf("missing margin or ratchet states: %+v", tree)
	}

	paths := make([]string, 0, 34)
	for i := 0; i < 22; i++ {
		p := fmt.Sprintf("target/source-%02d.go", i)
		writeTreeFile(t, root, p, "package p\n")
		paths = append(paths, p)
	}
	for i := 0; i < 11; i++ {
		p := fmt.Sprintf("target/child-%02d/deep_test.go", i)
		writeTreeFile(t, root, p, "package p\n")
		paths = append(paths, p)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_entries_allowlist.txt"), []byte("target 13\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_files_allowlist.txt"), []byte("target 22\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := static.InspectTree(root, "target", paths)
	if err != nil {
		t.Fatal(err)
	}
	if held.EntryDebt != 13 || held.EntryState != "held_debt" {
		t.Fatalf("combined limits/entry held state: debt=%d state=%s", held.EntryDebt, held.EntryState)
	}
	if held.Files.Current != 22 || held.FileState != "held_debt" {
		t.Fatalf("file allowance held state: %+v %s", held.Files, held.FileState)
	}
	boundaryPaths := append([]string(nil), paths[:21]...)
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_files_allowlist.txt"), []byte("target 22\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	boundary, err := static.InspectTree(root, "target", boundaryPaths)
	if err != nil {
		t.Fatal(err)
	}
	if boundary.Files.Current != 21 || boundary.FileState != "cleanup" {
		t.Fatalf("exact-boundary file cleanup: count=%d state=%s", boundary.Files.Current, boundary.FileState)
	}
	if held.EntryRecorded == nil || *held.EntryRecorded != 13 {
		t.Fatalf("entry allowance not reported: %+v", held.EntryRecorded)
	}
	if held.Sources.Remaining != 0 || held.ChildCodeDirectories.Remaining != 0 {
		t.Fatalf("remaining capacity: %+v %+v", held.Sources, held.ChildCodeDirectories)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_entries_allowlist.txt"), []byte("target 12\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_files_allowlist.txt"), []byte("target 21\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	growth, err := static.InspectTree(root, "target", paths)
	if err != nil {
		t.Fatal(err)
	}
	if growth.EntryState != "growth" {
		t.Fatalf("entry growth state: %s", growth.EntryState)
	}
	if growth.FileState != "growth" {
		t.Fatalf("file growth state: %s", growth.FileState)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_entries_allowlist.txt"), []byte("target 12\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_files_allowlist.txt"), []byte("target 22\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12; i++ {
		if err := os.Remove(filepath.Join(root, fmt.Sprintf("target/source-%02d.go", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 11; i++ {
		if err := os.Remove(filepath.Join(root, fmt.Sprintf("target/child-%02d/deep_test.go", i))); err != nil {
			t.Fatal(err)
		}
	}
	cleanupPaths := paths[12:22]
	cleanup, err := static.InspectTree(root, "target", cleanupPaths)
	if err != nil {
		t.Fatal(err)
	}
	if cleanup.EntryState != "cleanup" {
		t.Fatalf("entry cleanup state: %s", cleanup.EntryState)
	}
	if cleanup.FileState != "cleanup" {
		t.Fatalf("file cleanup state: %s", cleanup.FileState)
	}
}

func TestTreeCommandOutput(t *testing.T) {
	root := treeFixture(t)
	entryPath := filepath.Join(root, ".githooks", "dir_entries_allowlist.txt")
	if err := os.WriteFile(entryPath, []byte("space dir 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".githooks", "dir_files_allowlist.txt"), []byte("space dir 3\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	run := func(jsonOutput bool) []byte {
		t.Helper()
		cmd := NewCommand()
		var out strings.Builder
		cmd.SetOut(&out)
		args := []string{"tree", filepath.Join(root, "space dir")}
		if jsonOutput {
			args = append(args, "--json")
		}
		cmd.SetArgs(args)
		if err := cmd.Execute(); err != nil {
			t.Fatalf("execute tree: %v", err)
		}
		return []byte(out.String())
	}

	jsonOut := run(true)
	var got struct {
		Directory  string `json:"directory"`
		Membership string `json:"membership"`
		Sources    struct {
			Current int `json:"current"`
			Limit   int `json:"limit"`
		} `json:"direct_sources"`
		Files struct {
			Current  int    `json:"current"`
			Limit    int    `json:"limit"`
			Recorded *int   `json:"recorded"`
			State    string `json:"state"`
		} `json:"direct_files_including_tests"`
		LineFiles []struct {
			Path   string `json:"path"`
			Lines  int    `json:"lines"`
			Margin int    `json:"margin"`
		} `json:"files"`
		EntryDebt     int    `json:"entry_excess"`
		EntryRecorded *int   `json:"entry_allowance"`
		EntryState    string `json:"entry_ratchet_state"`
	}
	if err := json.Unmarshal(jsonOut, &got); err != nil {
		t.Fatalf("decode JSON: %v\n%s", err, jsonOut)
	}
	if got.Directory != "space dir" || got.Membership != "git ls-files index" {
		t.Fatalf("directory/provenance: %+v", got)
	}
	if got.Sources.Current != 2 || got.Sources.Limit != 10 {
		t.Fatalf("source counts: %+v", got.Sources)
	}
	if got.Files.Current != 3 || got.Files.Limit != 21 || got.Files.State != "cleanup" || got.Files.Recorded == nil || *got.Files.Recorded != 3 {
		t.Fatalf("file counts/state: %+v", got.Files)
	}
	if got.EntryDebt != 0 || got.EntryState != "cleanup" || got.EntryRecorded == nil || *got.EntryRecorded != 0 {
		t.Fatalf("entry allowance state: %+v", got)
	}
	foundMargin := false
	for _, f := range got.LineFiles {
		if f.Path == "space dir/a.go" {
			foundMargin = true
			if f.Lines != 2 || f.Margin != 878 {
				t.Fatalf("JSON line margin = %d/%d", f.Lines, f.Margin)
			}
		}
	}
	if !foundMargin {
		t.Fatal("JSON file list omitted a.go")
	}

	text := string(run(false))
	for _, want := range []string{"space dir (index membership; working-tree contents)", "Sources 2/10", "files incl. tests 3/21", "Entry allowance: cleanup (current excess 0; recorded 0)", "file allowance: cleanup (current debt 0; recorded 3)", "Untracked files excluded; require headroom if later tracked.", "Planning margin: 880 lines.", "2 lines (880 margin 878): space dir/a.go"} {
		if !strings.Contains(text, want) {
			t.Fatalf("text output missing %q:\n%s", want, text)
		}
	}
}

func TestTreePlanningMarginCanBeNegative(t *testing.T) {
	root := treeFixture(t)
	content := strings.Repeat("x\n", 881)
	if err := os.WriteFile(filepath.Join(root, "space dir", "long.ts"), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	c := platform.Command(context.Background(), "git", "add", "-A")
	c.Dir = root
	if b, err := c.CombinedOutput(); err != nil {
		t.Fatalf("git add: %s %v", b, err)
	}
	tree, err := RunTree(context.Background(), filepath.Join(root, "space dir"))
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range tree.FilesByLineCount {
		if f.Path == "space dir/long.ts" {
			found = true
			if f.Lines != 881 || f.Margin != -1 {
				t.Fatalf("line count/margin = %d/%d", f.Lines, f.Margin)
			}
		}
	}
	if !found {
		t.Fatal("long tracked source absent from file inventory")
	}
	cmd := NewCommand()
	var output strings.Builder
	cmd.SetOut(&output)
	cmd.SetArgs([]string{"tree", filepath.Join(root, "space dir")})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("execute tree: %v", err)
	}
	if !strings.Contains(output.String(), "881 lines (880 margin -1): space dir/long.ts") {
		t.Fatalf("signed overage margin missing:\n%s", output.String())
	}
}

func TestTreeAbsoluteTargetUsesItsOwnWorktree(t *testing.T) {
	root := treeFixture(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Clean(cwd) == filepath.Clean(root) {
		t.Fatal("fixture unexpectedly equals process cwd")
	}
	tree, err := RunTree(context.Background(), filepath.Join(root, "space dir"))
	if err != nil {
		t.Fatalf("absolute fixture target with unrelated cwd: %v", err)
	}
	if tree.Directory != "space dir" || tree.Sources.Current != 2 || tree.Files.Current != 3 {
		t.Fatalf("absolute fixture result: directory=%q sources=%d files=%d", tree.Directory, tree.Sources.Current, tree.Files.Current)
	}
}

func TestTreeRelativeTargetUsesRepositoryRoot(t *testing.T) {
	root := treeFixture(t)
	nested := filepath.Join(root, "space dir", "child")
	original, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(nested); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Chdir(original); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	}()
	tree, err := RunTree(context.Background(), "space dir")
	if err != nil {
		t.Fatalf("repo-relative target from nested cwd: %v", err)
	}
	if tree.Directory != "space dir" {
		t.Fatalf("resolved directory = %q, want repo-relative space dir", tree.Directory)
	}
	if tree.Sources.Current != 2 || tree.Files.Current != 3 {
		t.Fatalf("repo-root target counts: sources=%d files=%d", tree.Sources.Current, tree.Files.Current)
	}
}

func TestTreeRelativeTargetRejectsOtherWorktree(t *testing.T) {
	root := treeFixture(t)
	outside := treeFixture(t)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(root); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Chdir(cwd); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	}()
	rel, err := filepath.Rel(root, outside)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), rel); err == nil {
		t.Fatal("relative path to another worktree accepted")
	}
}

func TestTreeInputErrors(t *testing.T) {
	root := treeFixture(t)
	if _, err := RunTree(context.Background(), filepath.Join(root, "missing")); err == nil {
		t.Fatal("missing target accepted")
	}
	if _, err := RunTree(context.Background(), t.TempDir()); err == nil {
		t.Fatal("outside target accepted")
	}
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0o700); err != nil {
		t.Fatal(err)
	}
	if tree, err := RunTree(context.Background(), empty); err != nil || tree.Directory != "empty" {
		t.Fatalf("empty existing directory: tree=%+v err=%v", tree, err)
	}
	entryPath := filepath.Join(root, ".githooks", "dir_entries_allowlist.txt")
	filePath := filepath.Join(root, ".githooks", "dir_files_allowlist.txt")
	if err := os.WriteFile(entryPath, []byte("malformed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), filepath.Join(root, "space dir")); err == nil {
		t.Fatal("malformed entry allowance accepted")
	}
	if err := os.WriteFile(entryPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(entryPath, []byte("space dir 1\nspace dir 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), filepath.Join(root, "space dir")); err == nil {
		t.Fatal("duplicate entry allowance accepted")
	}
	if err := os.WriteFile(entryPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filePath, []byte("malformed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), filepath.Join(root, "space dir")); err == nil {
		t.Fatal("malformed file allowance accepted")
	}
	if err := os.Remove(filePath); err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), filepath.Join(root, "space dir")); err == nil {
		t.Fatal("missing file allowance accepted")
	}
	if err := os.WriteFile(filePath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(entryPath); err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), filepath.Join(root, "space dir")); err == nil {
		t.Fatal("missing entry allowance accepted")
	}
	if err := os.WriteFile(entryPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "space dir", "a.go")); err != nil {
		t.Fatal(err)
	}
	if _, err := RunTree(context.Background(), filepath.Join(root, "space dir")); err == nil {
		t.Fatal("missing tracked file accepted")
	}
}

// A hook of another repository exports its own git variables. Tree must read
// the repository of its target directory.
func TestTreeIgnoresForeignGitHookEnv(t *testing.T) {
	root := treeFixture(t)
	other := treeFixture(t)
	writeTreeFile(t, other, "space dir/foreign.go", "package p\n")
	c := platform.Command(context.Background(), "git", "add", "-A")
	c.Dir = other
	if b, e := c.CombinedOutput(); e != nil {
		t.Fatalf("git add: %s %v", b, e)
	}
	t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
	t.Setenv("GIT_WORK_TREE", other)
	t.Setenv("GIT_INDEX_FILE", filepath.Join(other, ".git", "index"))

	tree, err := RunTree(context.Background(), filepath.Join(root, "space dir"))
	if err != nil {
		t.Fatal(err)
	}
	if tree.Sources.Current != 2 || tree.Files.Current != 3 {
		t.Fatalf("read another repository: sources=%d files=%d", tree.Sources.Current, tree.Files.Current)
	}
}

// A partial commit hands its pre-commit hook a temporary index of the same
// repository; Tree reports that membership.
func TestTreeKeepsHookIndexOfSameRepository(t *testing.T) {
	root := treeFixture(t)
	regular, err := os.ReadFile(filepath.Join(root, ".git", "index"))
	if err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(root, ".git", "next-index-1.lock")
	if err := os.WriteFile(partial, regular, 0o600); err != nil {
		t.Fatal(err)
	}
	writeTreeFile(t, root, "space dir/committing.go", "package p\n")
	c := platform.Command(context.Background(), "git", "add", "space dir/committing.go")
	c.Dir = root
	c.Env = append(os.Environ(), "GIT_INDEX_FILE="+partial)
	if b, e := c.CombinedOutput(); e != nil {
		t.Fatalf("git add: %s %v", b, e)
	}
	t.Setenv("GIT_INDEX_FILE", partial)

	tree, err := RunTree(context.Background(), filepath.Join(root, "space dir"))
	if err != nil {
		t.Fatal(err)
	}
	if tree.Sources.Current != 3 || tree.Files.Current != 4 {
		t.Fatalf("hook index of the same repository ignored: sources=%d files=%d", tree.Sources.Current, tree.Files.Current)
	}
}
