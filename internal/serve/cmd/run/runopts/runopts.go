// Package runopts holds the `rush run` run-input conveniences of lane
// RUSH-RUNOPTS: repeatable --prompt-file / --system-prompt-include and
// the --until-review-pass retry loop. Register is shared with
// `rush queue add`.
package runopts

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/PHPCraftdream/rush/internal/config"
	runfinish "github.com/PHPCraftdream/rush/internal/serve/cmd/run/finish"
)

const (
	// DefaultMaxAttempts is the --max-attempts default.
	DefaultMaxAttempts = 3
	// MaxAttemptsCap is the hard --max-attempts ceiling.
	MaxAttemptsCap = 10
	// PromptSizeLimitBytes is the existing prompt size limit of the
	// repository: the HTTP run API's prompt field cap (api.ApiRunMaxFieldBytes).
	PromptSizeLimitBytes = 100_000
)

// Flags holds the parsed and validated shared run-input flags of one
// invocation.
type Flags struct {
	UntilReviewPass      bool
	MaxAttempts          int
	PromptFileText       string
	SystemPromptIncludes []string
}

// Register adds the shared run-input flags to cmd, in the order the
// help output shows them.
func Register(cmd *cobra.Command) {
	cmd.Flags().Bool("until-review-pass", false, "When the automatic reviewer pass ends with verdict \"fail\", continue the SAME session automatically with the reviewer's findings appended (the same block --findings-from appends) until the verdict is pass or --max-attempts is spent. Only \"fail\" retries: error, unparsed, unverified, pass_with_notes and pass do not; any other run exit (timeout, provider_limit/rate_limited/peak_hours, canceled, verify_failed, stopped, queued) stops the loop. --verify still runs inside each attempt before the reviewer. Requires --role smart and a configured reviewer model; refused before the run starts for --role reviewer, any other role, or a missing reviewer (names the missing reviewer). Total --timeout and --max-cost bound all attempts: no attempt starts once the budget is gone. The final --json envelope describes the last attempt and adds attempts: [{attempt, exit_reason, review_verdict, duration_ms, cost_usd}].")
	cmd.Flags().Int("max-attempts", DefaultMaxAttempts, "Total attempts for --until-review-pass, default 3, hard cap 10 (allowed 1..10). Requires --until-review-pass.")
	cmd.Flags().StringArray("prompt-file", nil, "Read prompt text from this file (repeatable). Files are concatenated IN ORDER separated by one blank line, then the stdin/positional-argument prompt is appended if present. Unreadable, non-UTF-8, or a total above the 100000-byte prompt size limit (the HTTP run API prompt field limit) refuses before the run starts with the numbers. Example: rush run --role smart --prompt-file context.md --prompt-file task.md \"apply it\"")
	cmd.Flags().StringArray("system-prompt-include", nil, "Append this file's text to the effective system prompt (repeatable, applied in order, never replacing it). The base is --system-prompt/--system-prompt-file, else .rush/system-prompts/default.md, else empty; includes are separated and appended by one blank line and the result is persisted on the session like --system-prompt. A later run with no system-prompt flags keeps the stored prompt; a later run with --system-prompt-include recomputes base + new includes and overwrites the stored prompt (earlier includes are replaced, not merged). Unreadable or non-UTF-8 files refuse before the run starts.")
}

// Read parses and validates the shared run-input flags. Everything that
// can fail (unreadable files, a missing reviewer model, an invalid role
// combination) fails here, before the run starts.
func Read(cmd *cobra.Command, role string) (Flags, error) {
	until, _ := cmd.Flags().GetBool("until-review-pass")
	maxAttempts, _ := cmd.Flags().GetInt("max-attempts")
	maxChanged := cmd.Flags().Changed("max-attempts")

	if maxChanged && !until {
		return Flags{}, fmt.Errorf("--max-attempts requires --until-review-pass")
	}
	// Validate the range whenever the flag was set explicitly; the
	// unchanged default (3) is in range by construction.
	if maxChanged && (maxAttempts < 1 || maxAttempts > MaxAttemptsCap) {
		return Flags{}, fmt.Errorf("--max-attempts: must be between 1 and %d (got %d)", MaxAttemptsCap, maxAttempts)
	}

	if until {
		roleName := role
		if roleName == "" {
			roleName = "smart"
		}
		modelType, err := runfinish.ValidateRunRole(roleName)
		if err != nil {
			return Flags{}, err
		}
		if modelType == config.SelectedModelTypeReviewer {
			return Flags{}, fmt.Errorf("--until-review-pass is incompatible with --role reviewer: a reviewer run never gets the automatic reviewer pass (the pass only runs after --role smart)")
		}
		if modelType != config.SelectedModelTypeSmart || runfinish.RequestedRunRole(roleName) != "" {
			return Flags{}, fmt.Errorf("--until-review-pass requires --role smart (got --role %q): the automatic reviewer pass never runs for this role", roleName)
		}
		cwd, err := resolveCwdNoChdir(cmd)
		if err != nil {
			return Flags{}, fmt.Errorf("--until-review-pass: resolve working directory: %w", err)
		}
		dataDir := ""
		if flag := cmd.Flags().Lookup("data-dir"); flag != nil {
			dataDir = flag.Value.String()
		} else if flag := cmd.InheritedFlags().Lookup("data-dir"); flag != nil {
			dataDir = flag.Value.String()
		}
		configured, err := config.ReviewerModelConfigured(cwd, dataDir)
		if err != nil {
			return Flags{}, fmt.Errorf("--until-review-pass: resolve the configured reviewer model: %w", err)
		}
		if !configured {
			return Flags{}, fmt.Errorf("--until-review-pass: no reviewer model is configured (models.reviewer is unset); configure one with 'rush models use <smart> <fast> --reviewer <model>'")
		}
	}

	paths, _ := cmd.Flags().GetStringArray("prompt-file")
	text, err := readPromptFiles(paths)
	if err != nil {
		return Flags{}, err
	}

	includes, _ := cmd.Flags().GetStringArray("system-prompt-include")
	// Validate every include now (readable, valid UTF-8) so a bad file
	// refuses before anything runs; the contents are read again later by
	// ResolveSystemPrompt.
	for i, path := range includes {
		if _, err := readUTF8File("--system-prompt-include", path); err != nil {
			return Flags{}, err
		}
		// Absolute: a queued task runs later from another directory.
		if includes[i], err = filepath.Abs(path); err != nil {
			return Flags{}, fmt.Errorf("--system-prompt-include: resolve %q: %w", path, err)
		}
	}

	return Flags{
		UntilReviewPass:      until,
		MaxAttempts:          maxAttempts,
		PromptFileText:       text,
		SystemPromptIncludes: includes,
	}, nil
}

// readUTF8File reads path and refuses anything unreadable or not valid
// UTF-8, naming the flag that produced the path.
func readUTF8File(flagName, path string) (string, error) {
	bts, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("%s: cannot read %q: %w", flagName, path, err)
	}
	if !utf8.Valid(bts) {
		// Walk runes until the first decoding failure to name the
		// exact byte offset in the error.
		offset := 0
		for offset < len(bts) {
			r, size := utf8.DecodeRune(bts[offset:])
			if r == utf8.RuneError && size == 1 {
				break
			}
			offset += size
		}
		return "", fmt.Errorf("%s: %q is not valid UTF-8 text (first invalid byte at offset %d)", flagName, path, offset)
	}
	return string(bts), nil
}

// readPromptFiles reads every --prompt-file in order, trims trailing
// newlines from each and joins them with one blank line. A total above
// the prompt size limit refuses with the numbers.
func readPromptFiles(paths []string) (string, error) {
	if len(paths) == 0 {
		return "", nil
	}
	parts := make([]string, 0, len(paths))
	for _, path := range paths {
		content, err := readUTF8File("--prompt-file", path)
		if err != nil {
			return "", err
		}
		parts = append(parts, strings.TrimRight(content, "\r\n"))
	}
	joined := strings.Join(parts, "\n\n")
	if len(joined) > PromptSizeLimitBytes {
		return "", fmt.Errorf("--prompt-file: total prompt from %d file(s) is %d bytes, over the %d-byte prompt size limit", len(paths), len(joined), PromptSizeLimitBytes)
	}
	return joined, nil
}

// JoinPromptFiles appends the positional/stdin prompt after the
// --prompt-file text, separated by one blank line.
func JoinPromptFiles(filesText, rest string) string {
	if filesText == "" {
		return rest
	}
	if rest == "" {
		return filesText
	}
	return strings.TrimRight(filesText, "\n") + "\n\n" + rest
}

// AppendSystemPromptIncludes appends the includes' text to the effective
// system prompt, separated by one blank line.
func AppendSystemPromptIncludes(base, includeText string) string {
	if includeText == "" {
		return base
	}
	if base == "" {
		return includeText
	}
	return strings.TrimRight(base, "\n") + "\n\n" + includeText
}

// ReadSystemPromptIncludes reads every --system-prompt-include in order,
// trims trailing newlines from each and joins them with one blank line.
func ReadSystemPromptIncludes(paths []string) (string, error) {
	if len(paths) == 0 {
		return "", nil
	}
	parts := make([]string, 0, len(paths))
	for _, path := range paths {
		content, err := readUTF8File("--system-prompt-include", path)
		if err != nil {
			return "", err
		}
		parts = append(parts, strings.TrimRight(content, "\r\n"))
	}
	return strings.Join(parts, "\n\n"), nil
}

// ResolveSystemPrompt computes the effective system prompt: the explicit
// flags, else the auto-loaded .rush/system-prompts/default.md, then the
// includes appended. Progress goes to stderr.
func ResolveSystemPrompt(cmd *cobra.Command, flagPrompt, flagFile string, includes []string, stderr io.Writer) (string, error) {
	if flagPrompt != "" && flagFile != "" {
		return "", fmt.Errorf("--system-prompt and --system-prompt-file are mutually exclusive")
	}
	if flagFile != "" {
		bts, err := os.ReadFile(flagFile)
		if err != nil {
			return "", fmt.Errorf("failed to read --system-prompt-file: %w", err)
		}
		flagPrompt = string(bts)
	}
	effective := flagPrompt
	if effective == "" {
		if cwd, cwdErr := resolveCwdNoChdir(cmd); cwdErr == nil {
			autoPath := filepath.Join(cwd, ".rush", "system-prompts", "default.md")
			if bts, err := os.ReadFile(autoPath); err == nil && len(bts) > 0 {
				effective = string(bts)
				fmt.Fprintf(stderr, "auto-loaded system prompt from %s (%d bytes)\n", autoPath, len(bts))
			}
		}
	}
	includeText, err := ReadSystemPromptIncludes(includes)
	if err != nil {
		return "", err
	}
	return AppendSystemPromptIncludes(effective, includeText), nil
}

// resolveCwdNoChdir resolves the effective working directory WITHOUT
// calling os.Chdir: the --cwd flag value made absolute, else the
// process working directory. A validation read must never change
// process state.
func resolveCwdNoChdir(cmd *cobra.Command) (string, error) {
	value := ""
	if flag := cmd.Flags().Lookup("cwd"); flag != nil {
		value = flag.Value.String()
	} else if flag := cmd.InheritedFlags().Lookup("cwd"); flag != nil {
		value = flag.Value.String()
	}
	if value == "" {
		return os.Getwd()
	}
	return filepath.Abs(value)
}
