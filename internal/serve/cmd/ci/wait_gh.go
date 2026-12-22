package ci

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	"github.com/PHPCraftdream/rush/internal/kit/sys/platform"
)

const (
	ghProgram    = "gh"
	ghAcceptJSON = "application/vnd.github+json"
)

// ghOutput captures the result of one gh invocation.
type ghOutput struct {
	stdout string
	stderr string
	code   int
}

// ghHTTPResponse is a parsed `gh api -i` response.
type ghHTTPResponse struct {
	status int
	etag   string
	body   string
}

// runGh runs gh and reports a non-zero exit as an output code, not an error.
func runGh(ctx context.Context, args ...string) (ghOutput, error) {
	cmd := platform.Command(ctx, ghProgram, args...)
	gitcmd.StripHookEnv(cmd)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return ghOutput{stdout: stdout.String(), stderr: stderr.String(), code: exitErr.ExitCode()}, nil
		}
		return ghOutput{stdout: stdout.String(), stderr: stderr.String()}, fmt.Errorf("running gh %s: %w", strings.Join(args, " "), err)
	}
	return ghOutput{stdout: stdout.String(), stderr: stderr.String(), code: 0}, nil
}

// haveEnvGhToken reports whether GH_TOKEN or GITHUB_TOKEN is set.
func haveEnvGhToken() bool {
	return strings.TrimSpace(os.Getenv("GH_TOKEN")) != "" || strings.TrimSpace(os.Getenv("GITHUB_TOKEN")) != ""
}

// preflightGh verifies gh is installed and authenticated.
func preflightGh(ctx context.Context) error {
	if _, err := exec.LookPath(ghProgram); err != nil {
		return fmt.Errorf("`gh` (GitHub CLI) was not found on PATH: install it from https://cli.github.com/ and run `gh auth login` (then re-run `rush ci wait`)")
	}
	out, err := runGh(ctx, "auth", "status")
	if err != nil {
		return err
	}
	if out.code != 0 && !haveEnvGhToken() {
		detail := strings.TrimSpace(out.stderr)
		if detail == "" {
			detail = strings.TrimSpace(out.stdout)
		}
		return fmt.Errorf("`gh` is not authenticated for GitHub: run `gh auth login` (or set GH_TOKEN); gh auth status reported: %s", detail)
	}
	return nil
}

// parseGhInclude parses `gh api -i` output into status, headers and body.
func parseGhInclude(raw string) (ghHTTPResponse, error) {
	text := strings.ReplaceAll(raw, "\r\n", "\n")
	if strings.TrimSpace(text) == "" {
		return ghHTTPResponse{}, fmt.Errorf("empty gh api output")
	}
	lines := strings.Split(text, "\n")
	first := strings.TrimSpace(lines[0])
	fields := strings.Fields(first)
	if len(fields) < 2 || !strings.HasPrefix(fields[0], "HTTP/") {
		return ghHTTPResponse{}, fmt.Errorf("gh api output does not start with an HTTP status line: %q", first)
	}
	var status int
	if _, err := fmt.Sscanf(fields[1], "%d", &status); err != nil {
		return ghHTTPResponse{}, fmt.Errorf("gh api status line %q has no numeric status: %w", first, err)
	}
	resp := ghHTTPResponse{status: status}
	bodyStart := -1
	for i := 1; i < len(lines); i++ {
		line := strings.TrimRight(lines[i], "\r")
		if strings.TrimSpace(line) == "" {
			bodyStart = i + 1
			break
		}
		idx := strings.Index(line, ":")
		if idx <= 0 {
			continue
		}
		name := strings.TrimSpace(line[:idx])
		value := strings.TrimSpace(line[idx+1:])
		if strings.EqualFold(name, "ETag") {
			resp.etag = value
		}
	}
	if bodyStart >= 0 && bodyStart < len(lines) {
		resp.body = strings.Join(lines[bodyStart:], "\n")
	}
	return resp, nil
}

// describeGhFailure renders a failed gh invocation as one line.
func describeGhFailure(args []string, out ghOutput) string {
	detail := strings.TrimSpace(out.stderr)
	if detail == "" {
		detail = strings.TrimSpace(out.stdout)
	}
	if len(detail) > 500 {
		detail = detail[:500]
	}
	return fmt.Sprintf("gh %s exited %d: %s", strings.Join(args, " "), out.code, detail)
}

// looksLikeNotFound reports whether gh reported an HTTP 404.
func looksLikeNotFound(out ghOutput) bool {
	if strings.Contains(out.stderr, "HTTP 404") {
		return true
	}
	return strings.Contains(strings.ToLower(out.stderr), "not found")
}

// stderrIsNotModified reports whether gh reported an HTTP 304.
func stderrIsNotModified(out ghOutput) bool {
	if strings.Contains(out.stderr, "HTTP 304") {
		return true
	}
	return strings.Contains(strings.ToLower(out.stderr), "not modified")
}

// repoAPIRoot returns the repo argument or gh's {owner}/{repo} placeholder.
func repoAPIRoot(repo string) string {
	if repo == "" {
		return "{owner}/{repo}"
	}
	return repo
}
