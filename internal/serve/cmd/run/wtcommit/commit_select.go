// Selection, message and envelope logic for `rush worktree commit`:
// lane-relative path validation, trailer handling, --exclude glob
// translation, and the --all / --paths / --from-last-run staging
// selections.
package wtcommit

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PHPCraftdream/rush/internal/kit/sys/gitcmd"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
)

// validateLaneRelPath normalizes and validates one lane-relative path:
// backslashes become forward slashes; empty values, NUL bytes, absolute
// paths (leading /, a Windows volume prefix, or a drive-letter colon in
// the first segment), any `..` segment, the lane root itself ("." after
// cleaning), and a first segment of .git (case-insensitive) are all
// refused. The cleaned slash path is returned.
func validateLaneRelPath(p string) (string, error) {
	p = strings.ReplaceAll(p, "\\", "/")
	if p == "" {
		return "", fmt.Errorf("path must not be empty")
	}
	if strings.ContainsRune(p, '\x00') {
		return "", fmt.Errorf("path %q must not contain NUL bytes", p)
	}
	if path.IsAbs(p) || strings.HasPrefix(p, "/") || filepath.VolumeName(p) != "" {
		return "", fmt.Errorf("path %q must be relative to the lane worktree", p)
	}
	first := p
	if i := strings.IndexByte(p, '/'); i >= 0 {
		first = p[:i]
	}
	if strings.Contains(first, ":") {
		return "", fmt.Errorf("path %q must be relative to the lane worktree", p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return "", fmt.Errorf("path %q must not contain a %q segment", p, "..")
		}
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == "" {
		return "", fmt.Errorf("path %q must name a path, not the lane root", p)
	}
	if strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("path %q must not escape the lane worktree", p)
	}
	if strings.EqualFold(strings.SplitN(cleaned, "/", 2)[0], ".git") {
		return "", fmt.Errorf("path %q must not start with the .git directory", p)
	}
	return cleaned, nil
}

// validateTrailer refuses a trailer line that cannot be appended
// verbatim: no carriage returns or newlines, the literal `": "` separator
// with a non-empty key of only letters, digits and hyphens starting
// alphanumeric, and a non-empty (after trimming spaces) value. The error
// message states the expected `Key: value` shape.
func validateTrailer(line string) error {
	if strings.ContainsAny(line, "\r\n") {
		return fmt.Errorf("trailer %q must be a single line without CR or LF "+
			"(trailer lines must have the `Key: value` shape)", line)
	}
	key, value, found := strings.Cut(line, ": ")
	if !found {
		return fmt.Errorf("trailer %q must have the `Key: value` shape", line)
	}
	if key == "" {
		return fmt.Errorf("trailer %q must have the `Key: value` shape with a non-empty key", line)
	}
	if !trailerKeyRE.MatchString(key) || !trailerKeyFirstRE.MatchString(key[:1]) {
		return fmt.Errorf("trailer key %q must contain only letters, digits and "+
			"hyphens and start with a letter or digit (trailer %q must have the "+
			"`Key: value` shape)", key, line)
	}
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("trailer %q must have the `Key: value` shape with a non-empty value", line)
	}
	return nil
}

// trailerKeyRE allows only letters, digits and hyphens in a trailer key.
var trailerKeyRE = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

// trailerKeyFirstRE requires the trailer key's first character to be
// alphanumeric.
var trailerKeyFirstRE = regexp.MustCompile(`^[A-Za-z0-9]$`)

// appendTrailers appends validated trailer lines as a last paragraph of
// the message. Without trailers the message is returned unchanged. With
// trailers the message bytes are preserved exactly as the prefix and one
// blank line is inserted only when needed before the trailer block,
// which itself ends with a newline.
func appendTrailers(message string, trailers []string) string {
	if len(trailers) == 0 {
		return message
	}
	var sep string
	switch {
	case strings.HasSuffix(message, "\n\n") || strings.HasSuffix(message, "\r\n\r\n"):
		sep = ""
	case strings.HasSuffix(message, "\n"):
		sep = "\n"
	default:
		sep = "\n\n"
	}
	return message + sep + strings.Join(trailers, "\n") + "\n"
}

// readMessage resolves the commit message from -m / --message-file:
// both at once is refused, neither is refused, an empty -m is refused,
// and the message file is read byte-exact (no CRLF rewriting) and must
// be valid UTF-8 and non-empty. It runs BEFORE ResolveCwd so a relative
// --message-file path resolves against the caller's cwd.
func readMessage(message, messageFile string, messageChanged, fileChanged bool) (string, error) {
	if messageChanged && fileChanged {
		return "", fmt.Errorf("-m and --message-file are mutually exclusive")
	}
	if !messageChanged && !fileChanged {
		return "", fmt.Errorf("a commit message is required: pass -m <text> or --message-file <file>")
	}
	if messageChanged {
		if strings.TrimSpace(message) == "" {
			return "", fmt.Errorf("commit message must not be empty")
		}
		return message, nil
	}
	if messageFile == "" {
		return "", fmt.Errorf("--message-file requires a file path")
	}
	data, err := os.ReadFile(messageFile)
	if err != nil {
		return "", fmt.Errorf("could not read message file %s: %w", messageFile, err)
	}
	if !utf8.Valid(data) {
		return "", fmt.Errorf("message file %s is not valid UTF-8", messageFile)
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return "", fmt.Errorf("message file %s is empty", messageFile)
	}
	return string(data), nil
}

// excludeGlob is one compiled --exclude pattern with its regular
// expression and whether it carries a slash (and so matches only the
// full slash path instead of also matching the base name).
type excludeGlob struct {
	re       *regexp.Regexp
	hasSlash bool
}

// compileExcludeGlobs compiles every --exclude glob into an anchored
// regexp: `**/` matches any leading directories (including none), `**`
// matches everything, `*` matches anything except a slash, `?` matches
// exactly one non-slash character, `[...]` is a character class (a
// leading `!` negates it), and every other regex metacharacter is
// escaped. An invalid pattern is refused.
func compileExcludeGlobs(globs []string) ([]excludeGlob, error) {
	compiled := make([]excludeGlob, 0, len(globs))
	for _, g := range globs {
		re, err := compileOneExcludeGlob(g)
		if err != nil {
			return nil, fmt.Errorf("invalid --exclude glob %q: %w", g, err)
		}
		compiled = append(compiled, excludeGlob{re: re, hasSlash: strings.Contains(g, "/")})
	}
	return compiled, nil
}

// compileOneExcludeGlob translates one glob into an anchored regexp.
func compileOneExcludeGlob(glob string) (*regexp.Regexp, error) {
	var b strings.Builder
	b.WriteString(`\A`)
	i := 0
	for i < len(glob) {
		c := glob[i]
		switch c {
		case '*':
			if i+1 < len(glob) && glob[i+1] == '*' {
				if i+2 < len(glob) && glob[i+2] == '/' {
					// `**/` matches any leading directories, or none.
					b.WriteString(`(?:.*/)?`)
					i += 3
				} else {
					b.WriteString(`.*`)
					i += 2
				}
				continue
			}
			b.WriteString(`[^/]*`)
			i++
		case '?':
			b.WriteString(`[^/]`)
			i++
		case '[':
			end := strings.IndexByte(glob[i+1:], ']')
			if end < 0 {
				return nil, fmt.Errorf("unterminated character class")
			}
			class := glob[i+1 : i+1+end]
			b.WriteString("[")
			if strings.HasPrefix(class, "!") {
				b.WriteString("^")
				class = class[1:]
			}
			b.WriteString(regexp.QuoteMeta(class))
			b.WriteString("]")
			i += end + 2
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
			i++
		}
	}
	b.WriteString(`\z`)
	return regexp.Compile(b.String())
}

// excluded reports whether relSlash matches any compiled exclude glob:
// a glob with a slash matches the full slash path only; a glob without a
// slash matches the full path OR the base name (so `*.md` excludes at
// any depth).
func excluded(globs []excludeGlob, relSlash string) bool {
	base := path.Base(relSlash)
	for _, g := range globs {
		if g.re.MatchString(relSlash) {
			return true
		}
		if !g.hasSlash && g.re.MatchString(base) {
			return true
		}
	}
	return false
}

// applyExcludes filters candidates through the compiled globs,
// preserving order.
func applyExcludes(candidates []string, globs []excludeGlob) []string {
	kept := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if !excluded(globs, c) {
			kept = append(kept, c)
		}
	}
	return kept
}

// resultArchiveTimeLayout is the timestamp format run_worktree.go embeds
// in archived envelope names.
const resultArchiveTimeLayout = "20060102T150405.000000000Z"

// envelopeStaleness states whether the envelope file that was read is
// the newest attempt of its session. This mirrors the algorithm in
// internal/serve/cmd/admin/reports/result_reconstruct.go; importing it
// here would create an import cycle, so it is replicated locally.
func envelopeStaleness(resolvedPath string) (bool, string) {
	base := filepath.Base(resolvedPath)
	if stamp, ok := archiveStampOf(base); ok {
		return true, "no latest envelope for this session; showing archived attempt " +
			stamp.UTC().Format(resultArchiveTimeLayout) +
			" (the run that superseded it never wrote a latest envelope)"
	}
	id, ok := sessionIDOfEnvelopeName(base)
	if !ok {
		return false, ""
	}
	archives := archiveStamps(filepath.Dir(resolvedPath), id)
	if len(archives) == 0 {
		return false, ""
	}
	newest := archives[len(archives)-1]
	st, err := os.Stat(resolvedPath)
	if err != nil {
		return false, ""
	}
	if !st.ModTime().After(newest) {
		return true, "this envelope predates the newest archived attempt " +
			newest.UTC().Format(resultArchiveTimeLayout) +
			" (a newer run started but its envelope never became the latest file)"
	}
	return false, ""
}

// archiveStampOf extracts the archive timestamp from a file named
// <id>.<stamp>.out. The stamp itself contains a dot, so the candidate is
// taken positionally: the last 27 characters (<dot> + the 26-character
// stamp) must parse as the archive layout.
func archiveStampOf(base string) (time.Time, bool) {
	name := strings.TrimSuffix(base, ".out")
	if name == base || len(name) < 27 || name[len(name)-27] != '.' {
		return time.Time{}, false
	}
	stamp := name[len(name)-26:]
	parsed, err := time.Parse(resultArchiveTimeLayout, stamp)
	if err != nil || parsed.UTC().Format(resultArchiveTimeLayout) != stamp {
		return time.Time{}, false
	}
	return parsed, true
}

// sessionIDOfEnvelopeName returns the session id of an envelope file
// name, or false when the name does not look like <id>.out at all.
func sessionIDOfEnvelopeName(base string) (string, bool) {
	if !strings.HasSuffix(base, ".out") {
		return "", false
	}
	id := strings.TrimSuffix(base, ".out")
	if id == "" || strings.ContainsAny(id, `/\`) {
		return "", false
	}
	return id, true
}

// archiveStamps returns the sorted archive timestamps of session id in
// dir, oldest first.
func archiveStamps(dir, id string) []time.Time {
	matches, err := filepath.Glob(filepath.Join(dir, id+".*.out"))
	if err != nil {
		return nil
	}
	var stamps []time.Time
	for _, m := range matches {
		if stamp, ok := archiveStampOf(filepath.Base(m)); ok {
			stamps = append(stamps, stamp)
		}
	}
	sort.Slice(stamps, func(i, j int) bool { return stamps[i].Before(stamps[j]) })
	return stamps
}

// lastRunSelection builds the staging selection from the lane session's
// last run envelope: exactly changed_files paths (plus rename sources)
// and deleted_files paths. The envelope is resolved via cliout, checked
// for staleness, synthesized emptiness, missing lists and truncation,
// and every path is validated, checked against .gitignore, expanded when
// it names a directory, and dropped when it neither exists nor is
// tracked. Exclude globs are applied last.
func lastRunSelection(
	ctx context.Context, slug, wt string, globs []excludeGlob,
) ([]string, error) {
	path, err := cliout.ResolveEnvelopePath(slug)
	if err != nil {
		return nil, fmt.Errorf("--from-last-run: %w", err)
	}
	_, env, m, err := cliout.LoadEnvelope(path)
	if err != nil {
		return nil, fmt.Errorf("--from-last-run: %w", err)
	}
	session := env.SessionID
	if session == "" {
		session = slug
	}
	if stale, reason := envelopeStaleness(path); stale {
		return nil, fmt.Errorf("--from-last-run: the last run envelope for session %s (%s) "+
			"is stale: %s; use --paths or --all", session, path, reason)
	}
	if syn, _ := m["synthesized"].(bool); syn &&
		env.ChangedFiles == nil && len(env.DeletedFiles) == 0 {
		return nil, fmt.Errorf("--from-last-run: the last run envelope for session %s is "+
			"synthesized (written by the --worktree mirror writer without stdout) and "+
			"carries no changed_files/deleted_files lists; use --paths or --all", session)
	}
	if env.ChangedFiles == nil && len(env.DeletedFiles) == 0 {
		return nil, fmt.Errorf("--from-last-run: the last run envelope for session %s "+
			"carries no changed_files or deleted_files lists; use --paths or --all", session)
	}
	if env.ChangedFilesTruncated || env.DeletedFilesTruncated {
		return nil, fmt.Errorf("--from-last-run: the last run envelope for session %s "+
			"carries a truncated changed_files/deleted_files list (cut at 500 entries, "+
			"so the list is incomplete); use --all or --paths instead", session)
	}

	var raw []string
	if env.ChangedFiles != nil {
		for _, f := range *env.ChangedFiles {
			raw = append(raw, f.Path)
			if f.From != "" {
				raw = append(raw, f.From)
			}
		}
	}
	raw = append(raw, env.DeletedFiles...)

	seen := make(map[string]bool, len(raw))
	var selected []string
	for _, p := range raw {
		rel, err := validateLaneRelPath(p)
		if err != nil {
			return nil, fmt.Errorf("--from-last-run: envelope path %q is not a safe "+
				"lane-relative path: %w", p, err)
		}
		if seen[rel] {
			continue
		}
		seen[rel] = true
		abs := filepath.Join(wt, filepath.FromSlash(rel))
		ignored, err := gitcmd.IsIgnored(ctx, wt, abs)
		if err != nil {
			return nil, err
		}
		if ignored {
			return nil, fmt.Errorf("--from-last-run: path %s is ignored by .gitignore; "+
				"ignored files are never staged", rel)
		}
		kept, _, err := keepOrExpandPath(ctx, wt, rel, abs)
		if err != nil {
			return nil, err
		}
		selected = append(selected, kept...)
	}
	selected = applyExcludes(selected, globs)
	return selected, nil
}

// keepOrExpandPath decides what a validated lane-relative path
// contributes to the selection: an existing non-directory is kept as-is; a
// directory or a path missing from disk (a deleted file or a deleted
// directory) becomes the status candidates at or under it, so excludes always
// see file paths. exists reports whether the path is on disk.
func keepOrExpandPath(ctx context.Context, wt, rel, abs string) (kept []string, exists bool, err error) {
	st, err := os.Lstat(abs)
	if err != nil && !os.IsNotExist(err) {
		return nil, false, fmt.Errorf("could not inspect %s: %w", abs, err)
	}
	exists = err == nil
	if exists && !st.IsDir() {
		return []string{rel}, true, nil
	}
	candidates, err := statusCandidates(ctx, wt)
	if err != nil {
		return nil, exists, err
	}
	for _, c := range candidates {
		if c == rel || strings.HasPrefix(c, rel+"/") {
			kept = append(kept, c)
		}
	}
	return kept, exists, nil
}

// pathsSelection builds the staging selection from explicit --paths
// values: every path is validated and deduplicated, the exclude globs
// are applied to the values first (an excluded path is dropped instead of
// refused), each remaining path is checked against .gitignore (ignored paths
// are refused outright), expanded when it names a directory, and refused when
// it neither exists nor has a change; the globs then filter the expansion.
func pathsSelection(ctx context.Context, wt string, rawPaths []string, globs []excludeGlob) ([]string, error) {
	seen := make(map[string]bool, len(rawPaths))
	var validated []string
	for _, p := range rawPaths {
		rel, err := validateLaneRelPath(p)
		if err != nil {
			return nil, err
		}
		if seen[rel] {
			continue
		}
		seen[rel] = true
		validated = append(validated, rel)
	}
	validated = applyExcludes(validated, globs)

	var selected []string
	for _, rel := range validated {
		abs := filepath.Join(wt, filepath.FromSlash(rel))
		ignored, err := gitcmd.IsIgnored(ctx, wt, abs)
		if err != nil {
			return nil, err
		}
		if ignored {
			return nil, fmt.Errorf("path %s is ignored by .gitignore; ignored files "+
				"are never staged or forced", rel)
		}
		kept, exists, err := keepOrExpandPath(ctx, wt, rel, abs)
		if err != nil {
			return nil, err
		}
		if !exists && len(kept) == 0 {
			return nil, fmt.Errorf("path %s does not exist in the lane worktree "+
				"and is not tracked", rel)
		}
		selected = append(selected, kept...)
	}
	return applyExcludes(selected, globs), nil
}

// allSelection builds the staging selection for --all: without exclude
// globs it returns stageAll=true, meaning the caller stages everything
// with `git add -A -- .`; with globs it returns the filtered candidate
// file list (possibly empty). Excludes are also checked in the other
// direction: pre-staged paths outside the selection are refused BEFORE
// any staging, since this command never resets the index.
func allSelection(ctx context.Context, wt string, globs []excludeGlob) (selected []string, stageAll bool, err error) {
	if len(globs) == 0 {
		return nil, true, nil
	}
	candidates, err := statusCandidates(ctx, wt)
	if err != nil {
		return nil, false, err
	}
	return applyExcludes(candidates, globs), false, nil
}

// checkStagedWithinSelection refuses when the lane index already holds
// staged paths outside the selection: this command never resets the
// index, so the operator must commit or unstage them first.
func checkStagedWithinSelection(ctx context.Context, wt string, selected []string) error {
	staged, err := stagedPaths(ctx, wt)
	if err != nil {
		return err
	}
	selSet := make(map[string]bool, len(selected))
	for _, s := range selected {
		selSet[s] = true
	}
	for _, s := range staged {
		if selSet[s] {
			continue
		}
		covered := false
		for _, sel := range selected {
			if strings.HasPrefix(s, sel+"/") {
				covered = true
				break
			}
		}
		if !covered {
			return fmt.Errorf("the lane index already has staged changes outside "+
				"the selection: %s; commit or unstage them first (this command "+
				"never resets the index)", s)
		}
	}
	return nil
}
