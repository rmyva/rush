package runopts

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestRegisterFlags(t *testing.T) {
	t.Parallel()

	cmd := &cobra.Command{Use: "x"}
	Register(cmd)

	until := cmd.Flags().Lookup("until-review-pass")
	require.NotNil(t, until)
	require.Equal(t, "bool", until.Value.Type())
	require.Equal(t, "false", until.DefValue)
	require.NotEmpty(t, until.Usage)
	require.Contains(t, until.Usage, "fail")
	require.Contains(t, until.Usage, "smart")
	require.Contains(t, until.Usage, "attempts")

	maxAttempts := cmd.Flags().Lookup("max-attempts")
	require.NotNil(t, maxAttempts)
	require.Equal(t, "int", maxAttempts.Value.Type())
	require.Equal(t, "3", maxAttempts.DefValue)
	require.NotEmpty(t, maxAttempts.Usage)

	promptFile := cmd.Flags().Lookup("prompt-file")
	require.NotNil(t, promptFile)
	require.Equal(t, "stringArray", promptFile.Value.Type())
	require.Equal(t, "[]", promptFile.DefValue)
	require.NotEmpty(t, promptFile.Usage)
	require.Contains(t, promptFile.Usage, "100000")
	require.Contains(t, promptFile.Usage, "repeatable")

	sysInclude := cmd.Flags().Lookup("system-prompt-include")
	require.NotNil(t, sysInclude)
	require.Equal(t, "stringArray", sysInclude.Value.Type())
	require.Equal(t, "[]", sysInclude.DefValue)
	require.NotEmpty(t, sysInclude.Usage)
}

func TestReadPromptFilesOrderAndJoin(t *testing.T) {
	t.Parallel()

	t.Run("order", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		a := filepath.Join(dir, "a.md")
		b := filepath.Join(dir, "b.md")
		require.NoError(t, os.WriteFile(a, []byte("A\n"), 0o644))
		require.NoError(t, os.WriteFile(b, []byte("B\n\n"), 0o644))

		got, err := readPromptFiles([]string{a, b})
		require.NoError(t, err)
		require.Equal(t, "A\n\nB", got)

		got, err = readPromptFiles([]string{b, a})
		require.NoError(t, err)
		require.Equal(t, "B\n\nA", got)
	})

	t.Run("nil paths", func(t *testing.T) {
		t.Parallel()
		got, err := readPromptFiles(nil)
		require.NoError(t, err)
		require.Equal(t, "", got)
	})

	t.Run("join", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, "rest", JoinPromptFiles("", "rest"))
		require.Equal(t, "files", JoinPromptFiles("files", ""))
		require.Equal(t, "files\n\nrest", JoinPromptFiles("files", "rest"))
		require.Equal(t, "files\n\nrest", JoinPromptFiles("files\n", "rest"))
	})
}

func TestPromptFileRefusals(t *testing.T) {
	t.Parallel()

	t.Run("missing file", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		missing := filepath.Join(dir, "missing.md")
		_, err := readPromptFiles([]string{missing})
		require.Error(t, err)
		require.Contains(t, err.Error(), "--prompt-file")
		require.Contains(t, err.Error(), missing)
		require.Contains(t, err.Error(), "cannot read")
	})

	t.Run("non utf8", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		bad := filepath.Join(dir, "bad.md")
		require.NoError(t, os.WriteFile(bad, []byte{0xff, 0xfe, 'a'}, 0o644))
		_, err := readPromptFiles([]string{bad})
		require.Error(t, err)
		require.Contains(t, err.Error(), "not valid UTF-8")
		require.Contains(t, err.Error(), "offset 0")
	})

	t.Run("size limit exceeded", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		a := filepath.Join(dir, "a.md")
		b := filepath.Join(dir, "b.md")
		require.NoError(t, os.WriteFile(a, []byte(strings.Repeat("x", 60000)), 0o644))
		require.NoError(t, os.WriteFile(b, []byte(strings.Repeat("x", 60000)), 0o644))
		_, err := readPromptFiles([]string{a, b})
		require.Error(t, err)
		require.Contains(t, err.Error(), "120002")
		require.Contains(t, err.Error(), "100000")
		require.Contains(t, err.Error(), "2 file(s)")
	})

	t.Run("size limit boundary", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		atLimit := filepath.Join(dir, "limit.md")
		require.NoError(t, os.WriteFile(atLimit, []byte(strings.Repeat("x", 100000)), 0o644))
		got, err := readPromptFiles([]string{atLimit})
		require.NoError(t, err)
		require.Len(t, got, 100000)

		over := filepath.Join(dir, "over.md")
		require.NoError(t, os.WriteFile(over, []byte(strings.Repeat("x", 100001)), 0o644))
		_, err = readPromptFiles([]string{over})
		require.Error(t, err)
		require.Contains(t, err.Error(), "100001")
		require.Contains(t, err.Error(), "100000")
	})
}

// newCwdCmd builds a command with the stand-in cwd flag pointed at dir.
func newCwdCmd(t *testing.T, dir string) *cobra.Command {
	t.Helper()
	cmd := &cobra.Command{Use: "x"}
	cmd.Flags().String("cwd", "", "")
	require.NoError(t, cmd.Flags().Set("cwd", dir))
	return cmd
}

func TestSystemPromptIncludesResolution(t *testing.T) {
	t.Parallel()

	setup := func(t *testing.T) (dir string, i1, i2 string) {
		t.Helper()
		dir = t.TempDir()
		i1 = filepath.Join(dir, "i1.md")
		i2 = filepath.Join(dir, "i2.md")
		require.NoError(t, os.WriteFile(i1, []byte("ONE\n"), 0o644))
		require.NoError(t, os.WriteFile(i2, []byte("TWO\n"), 0o644))
		return dir, i1, i2
	}

	t.Run("explicit base plus includes in order", func(t *testing.T) {
		t.Parallel()
		dir, i1, i2 := setup(t)
		got, err := ResolveSystemPrompt(newCwdCmd(t, dir), "BASE", "", []string{i1, i2}, io.Discard)
		require.NoError(t, err)
		require.Equal(t, "BASE\n\nONE\n\nTWO", got)
	})

	t.Run("no base no default file", func(t *testing.T) {
		t.Parallel()
		dir, i1, i2 := setup(t)
		got, err := ResolveSystemPrompt(newCwdCmd(t, dir), "", "", []string{i1, i2}, io.Discard)
		require.NoError(t, err)
		require.Equal(t, "ONE\n\nTWO", got)
	})

	t.Run("default md auto load", func(t *testing.T) {
		t.Parallel()
		dir, i1, _ := setup(t)
		autoDir := filepath.Join(dir, ".rush", "system-prompts")
		require.NoError(t, os.MkdirAll(autoDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(autoDir, "default.md"), []byte("DEFAULT\n"), 0o644))

		got, err := ResolveSystemPrompt(newCwdCmd(t, dir), "", "", []string{i1}, io.Discard)
		require.NoError(t, err)
		require.Equal(t, "DEFAULT\n\nONE", got)

		got, err = ResolveSystemPrompt(newCwdCmd(t, dir), "BASE", "", []string{i1}, io.Discard)
		require.NoError(t, err)
		require.Equal(t, "BASE\n\nONE", got)
	})

	t.Run("no includes explicit base unchanged", func(t *testing.T) {
		t.Parallel()
		dir, _, _ := setup(t)
		got, err := ResolveSystemPrompt(newCwdCmd(t, dir), "BASE", "", nil, io.Discard)
		require.NoError(t, err)
		require.Equal(t, "BASE", got)
	})

	t.Run("unreadable include", func(t *testing.T) {
		t.Parallel()
		dir, _, _ := setup(t)
		missing := filepath.Join(dir, "missing.md")
		_, err := ResolveSystemPrompt(newCwdCmd(t, dir), "BASE", "", []string{missing}, io.Discard)
		require.Error(t, err)
		require.Contains(t, err.Error(), "--system-prompt-include")
		require.Contains(t, err.Error(), missing)
		require.Contains(t, err.Error(), "cannot read")
	})

	t.Run("non utf8 include", func(t *testing.T) {
		t.Parallel()
		dir, _, _ := setup(t)
		bad := filepath.Join(dir, "bad.md")
		require.NoError(t, os.WriteFile(bad, []byte{0xff, 0xfe, 'a'}, 0o644))
		_, err := ResolveSystemPrompt(newCwdCmd(t, dir), "BASE", "", []string{bad}, io.Discard)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not valid UTF-8")
	})

	t.Run("flag prompt and file mutually exclusive", func(t *testing.T) {
		t.Parallel()
		dir, _, _ := setup(t)
		file := filepath.Join(dir, "base.md")
		require.NoError(t, os.WriteFile(file, []byte("BASE\n"), 0o644))
		_, err := ResolveSystemPrompt(newCwdCmd(t, dir), "PROMPT", file, nil, io.Discard)
		require.Error(t, err)
		require.Contains(t, err.Error(), "mutually exclusive")
	})

	t.Run("append includes table", func(t *testing.T) {
		t.Parallel()
		require.Equal(t, "", AppendSystemPromptIncludes("", ""))
		require.Equal(t, "base", AppendSystemPromptIncludes("base", ""))
		require.Equal(t, "inc", AppendSystemPromptIncludes("", "inc"))
		require.Equal(t, "base\n\ninc", AppendSystemPromptIncludes("base\n", "inc"))
	})
}

func TestReadFlagValidations(t *testing.T) {
	t.Run("max attempts without until", func(t *testing.T) {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		require.NoError(t, cmd.Flags().Set("max-attempts", "5"))
		_, err := Read(cmd, "smart")
		require.Error(t, err)
		require.Contains(t, err.Error(), "--max-attempts requires --until-review-pass")
	})

	t.Run("max attempts above cap", func(t *testing.T) {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		require.NoError(t, cmd.Flags().Set("until-review-pass", "true"))
		require.NoError(t, cmd.Flags().Set("max-attempts", "11"))
		_, err := Read(cmd, "smart")
		require.Error(t, err)
		require.Contains(t, err.Error(), "between 1 and 10")
		require.Contains(t, err.Error(), "11")
	})

	t.Run("max attempts zero", func(t *testing.T) {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		require.NoError(t, cmd.Flags().Set("until-review-pass", "true"))
		require.NoError(t, cmd.Flags().Set("max-attempts", "0"))
		_, err := Read(cmd, "smart")
		require.Error(t, err)
		require.Contains(t, err.Error(), "between 1 and 10")
		require.Contains(t, err.Error(), "0")
	})

	t.Run("reviewer role", func(t *testing.T) {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		require.NoError(t, cmd.Flags().Set("until-review-pass", "true"))
		_, err := Read(cmd, "reviewer")
		require.Error(t, err)
		require.Contains(t, err.Error(), "--role reviewer")
		require.Contains(t, err.Error(), "incompatible")
	})

	t.Run("fast role", func(t *testing.T) {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		require.NoError(t, cmd.Flags().Set("until-review-pass", "true"))
		_, err := Read(cmd, "fast")
		require.Error(t, err)
		require.Contains(t, err.Error(), "requires --role smart")
		require.Contains(t, err.Error(), `"fast"`)
	})

	t.Run("custom role", func(t *testing.T) {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		require.NoError(t, cmd.Flags().Set("until-review-pass", "true"))
		_, err := Read(cmd, "my-role")
		require.Error(t, err)
		require.Contains(t, err.Error(), "requires --role smart")
	})
}

func TestReadUntilReviewPassReviewerConfig(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("RUSH_GLOBAL_DATA", filepath.Join(dir, "data"))
	t.Setenv("RUSH_GLOBAL_CONFIG", filepath.Join(dir, "config"))
	t.Setenv("RUSH_GLOBAL_DIR", "")

	project := filepath.Join(dir, "project")
	require.NoError(t, os.MkdirAll(filepath.Join(project, ".rush"), 0o755))

	writeConfig := func(t *testing.T, body string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(project, ".rush", "rush.json"), []byte(body), 0o644))
	}

	// Build a command whose cwd and data-dir point at the project.
	build := func() *cobra.Command {
		cmd := &cobra.Command{Use: "x"}
		Register(cmd)
		cmd.Flags().String("cwd", "", "")
		cmd.Flags().String("data-dir", "", "")
		require.NoError(t, cmd.Flags().Set("cwd", project))
		require.NoError(t, cmd.Flags().Set("data-dir", filepath.Join(project, ".rush")))
		require.NoError(t, cmd.Flags().Set("until-review-pass", "true"))
		return cmd
	}

	t.Run("no reviewer configured", func(t *testing.T) {
		writeConfig(t, `{"options":{"disable_default_providers":true},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"}}}`)
		_, err := Read(build(), "smart")
		require.Error(t, err)
		require.Contains(t, err.Error(), "no reviewer model is configured")
		require.Contains(t, err.Error(), "models.reviewer")
	})

	t.Run("reviewer configured", func(t *testing.T) {
		writeConfig(t, `{"options":{"disable_default_providers":true},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"},"reviewer":{"provider":"local","model":"r"}}}`)
		flags, err := Read(build(), "smart")
		require.NoError(t, err)
		require.True(t, flags.UntilReviewPass)
		require.Equal(t, 3, flags.MaxAttempts)
		require.Equal(t, "", flags.PromptFileText)
	})

	t.Run("prompt files and includes", func(t *testing.T) {
		writeConfig(t, `{"options":{"disable_default_providers":true},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"},"reviewer":{"provider":"local","model":"r"}}}`)
		p1 := filepath.Join(project, "p1.md")
		p2 := filepath.Join(project, "p2.md")
		require.NoError(t, os.WriteFile(p1, []byte("ONE\n"), 0o644))
		require.NoError(t, os.WriteFile(p2, []byte("TWO\n"), 0o644))

		cmd := build()
		require.NoError(t, cmd.Flags().Set("prompt-file", p1))
		require.NoError(t, cmd.Flags().Set("prompt-file", p2))
		inc := filepath.Join(project, "inc.md")
		require.NoError(t, os.WriteFile(inc, []byte("INC\n"), 0o644))
		require.NoError(t, cmd.Flags().Set("system-prompt-include", inc))

		flags, err := Read(cmd, "smart")
		require.NoError(t, err)
		require.Equal(t, "ONE\n\nTWO", flags.PromptFileText)
		require.Equal(t, []string{inc}, flags.SystemPromptIncludes)

		fresh := build()
		require.NoError(t, fresh.Flags().Set("system-prompt-include", filepath.Join(project, "missing.md")))
		_, err = Read(fresh, "smart")
		require.Error(t, err)
		require.Contains(t, err.Error(), "--system-prompt-include")
		require.Contains(t, err.Error(), "cannot read")
	})

	t.Run("empty role defaults to smart", func(t *testing.T) {
		writeConfig(t, `{"options":{"disable_default_providers":true},"models":{"smart":{"provider":"local","model":"m"},"fast":{"provider":"local","model":"m"},"reviewer":{"provider":"local","model":"r"}}}`)
		_, err := Read(build(), "")
		require.NoError(t, err)
	})
}

// A queued task runs later from another directory, so stored include paths
// must be absolute.
func TestReadMakesIncludePathsAbsolute(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	require.NoError(t, os.WriteFile("rules.md", []byte("RULE"), 0o644))
	cmd := newCwdCmd(t, dir)
	Register(cmd)
	require.NoError(t, cmd.Flags().Set("system-prompt-include", "rules.md"))
	flags, err := Read(cmd, "smart")
	require.NoError(t, err)
	require.Len(t, flags.SystemPromptIncludes, 1)
	require.True(t, filepath.IsAbs(flags.SystemPromptIncludes[0]))
	require.FileExists(t, flags.SystemPromptIncludes[0])
}
