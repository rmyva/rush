// Package whatsnew implements `rush whatsnew` and the first-run update
// notice. It is operator-facing and read-only: it prints release notes for
// version-sectioned notes embedded at build time and, via Register, prints a
// one-line stderr hint when the stored state version differs from the running
// binary's version. The notice never fails a command.
package whatsnew

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/diag/version"
	"github.com/PHPCraftdream/rush/internal/kit/sys/shell"
	"github.com/spf13/cobra"
)

//go:embed notes.md
var notesMD string

// StateFileName is the plain-text state file (one version string + newline)
// kept next to the global config file, in the global data dir.
const StateFileName = "whatsnew.state"

type section struct {
	Version string
	Notes   string
}

// semver is a parsed strict semantic version. A leading "v" is not accepted.
type semver struct {
	major, minor, patch uint64
	pre                 []string
}

var versionRe = regexp.MustCompile(`\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?`)

// parseSemver parses MAJOR.MINOR.PATCH[-PRERELEASE]; malformed input is an
// error (refusal). Prerelease identifiers are dot-separated; numeric
// identifiers compare numerically, otherwise lexically, and numeric < alpha.
func parseSemver(s string) (semver, error) {
	var v semver
	if s == "" || strings.ContainsAny(s, " \t") {
		return v, fmt.Errorf("malformed version %q", s)
	}
	core, pre := s, ""
	if i := strings.IndexByte(s, '-'); i >= 0 {
		core, pre = s[:i], s[i+1:]
		if pre == "" {
			return v, fmt.Errorf("malformed version %q", s)
		}
	}
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return v, fmt.Errorf("malformed version %q", s)
	}
	nums := [3]uint64{}
	for i, p := range parts {
		if p == "" || len(p) > 19 || (len(p) > 1 && p[0] == '0') {
			return v, fmt.Errorf("malformed version %q", s)
		}
		n, err := strconv.ParseUint(p, 10, 64)
		if err != nil {
			return v, fmt.Errorf("malformed version %q", s)
		}
		nums[i] = n
	}
	v.major, v.minor, v.patch = nums[0], nums[1], nums[2]
	if pre != "" {
		for _, id := range strings.Split(pre, ".") {
			if id == "" {
				return v, fmt.Errorf("malformed version %q", s)
			}
			for _, r := range id {
				if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '-') {
					return v, fmt.Errorf("malformed version %q", s)
				}
			}
			v.pre = append(v.pre, id)
		}
	}
	return v, nil
}

func isNumeric(id string) bool {
	for _, r := range id {
		if r < '0' || r > '9' {
			return false
		}
	}
	return len(id) > 0
}

func comparePreID(a, b string) int {
	an, bn := isNumeric(a), isNumeric(b)
	switch {
	case an && bn:
		x, _ := strconv.ParseUint(a, 10, 64)
		y, _ := strconv.ParseUint(b, 10, 64)
		if x < y {
			return -1
		}
		if x > y {
			return 1
		}
		return 0
	case an:
		return -1
	case bn:
		return 1
	default:
		return strings.Compare(a, b)
	}
}

// compareSemver returns -1/0/1; core fields first, then prerelease (a version
// with a prerelease is lower than the same version without one).
func compareSemver(a, b semver) int {
	if a.major != b.major {
		if a.major < b.major {
			return -1
		}
		return 1
	}
	if a.minor != b.minor {
		if a.minor < b.minor {
			return -1
		}
		return 1
	}
	if a.patch != b.patch {
		if a.patch < b.patch {
			return -1
		}
		return 1
	}
	for i := 0; i < len(a.pre) && i < len(b.pre); i++ {
		if c := comparePreID(a.pre[i], b.pre[i]); c != 0 {
			return c
		}
	}
	switch {
	case len(a.pre) == 0 && len(b.pre) > 0:
		return 1
	case len(b.pre) == 0 && len(a.pre) > 0:
		return -1
	case len(a.pre) < len(b.pre):
		return -1
	case len(a.pre) > len(b.pre):
		return 1
	}
	return 0
}

// ParseNotes splits the embedded notes into version sections in file order
// (newest first). Lines starting "## " begin a section; the version is the
// trimmed remainder with optional surrounding "[ ]". Sections with malformed
// version headings are kept (they are only ignored by --since filtering).
func ParseNotes(md string) []section {
	var out []section
	var cur *section
	for _, line := range strings.Split(md, "\n") {
		if strings.HasPrefix(line, "## ") {
			ver := strings.TrimSpace(strings.TrimPrefix(line, "## "))
			ver = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(ver, "["), "]"))
			out = append(out, section{Version: ver})
			cur = &out[len(out)-1]
			continue
		}
		if cur == nil {
			continue
		}
		if strings.TrimSpace(line) == "" && cur.Notes == "" {
			continue
		}
		cur.Notes += line + "\n"
	}
	for i := range out {
		out[i].Notes = strings.TrimRight(out[i].Notes, "\n")
	}
	return out
}

// CurrentVersion extracts the semver from VersionLine() (release or dev
// format); falls back to version.Version, then to the first section's version.
func CurrentVersion() string {
	if m := versionRe.FindString(version.VersionLine()); m != "" {
		return m
	}
	if m := versionRe.FindString(version.Version); m != "" {
		return m
	}
	secs := ParseNotes(notesMD)
	if len(secs) > 0 {
		return secs[0].Version
	}
	return ""
}

func NewWhatsnewCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "whatsnew",
		Short: "Show release notes for the current version (or newer than --since)",
		Long: `Print the release notes embedded in this binary for the running version.

Purpose and intent:
  - Operator/parent-facing: run it from your own shell, not inside a lane
    agent; the agent guard refuses it inside a lane agent.
  - Read-only: it never writes configuration, sessions or worktrees.

Default behaviour:
  - Prints the notes section whose version equals the running binary's
    version. If no section matches (for example a dev build), all sections
    are printed. If there are no sections at all, nothing is printed.

--since <version>:
  - Prints only sections whose version is STRICTLY NEWER than <version>
    (semver greater-than; 0.3.0-alpha.1 is older than 0.3.0).
  - <version> must be a strict semver: MAJOR.MINOR.PATCH with an optional
    -PRERELEASE of dot-separated identifiers (numeric identifiers compare
    numerically and sort below alphanumeric ones; a prerelease sorts below
    the same version without one). A leading "v" is NOT accepted.
  - A malformed or empty value is a refusal (exit 1).

--json:
  - Prints ONE JSON object with snake_case fields: current_version (string),
    since (string, omitted when unset) and sections (array of
    {"version": "...", "notes": "..."}, never null). No plain-text lines.

Exit codes:
  0  success (including "nothing to show")
  1  refusal: malformed or empty --since, unexpected positional arguments,
     or an unknown flag; a refusal prints nothing to stdout and changes
     nothing.

This command pairs with the first-run update notice: when the binary's
version changes, rush prints "rush was updated to <version>, see
` + "`rush whatsnew`" + `" on stderr once, and remembers it in <global data
dir>/whatsnew.state (a plain file holding one version string).`,
		Example: `  rush whatsnew
  rush whatsnew --since 0.2.0-alpha.19
  rush whatsnew --since 0.3.0-alpha.1 --json`,
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE:         runWhatsnew,
	}
	cmd.Flags().String("since", "", "only show sections strictly newer than this strict semver (e.g. 0.2.0-alpha.19)")
	cmd.Flags().Bool("json", false, "print one JSON object instead of text")
	return cmd
}

func runWhatsnew(cmd *cobra.Command, args []string) error {
	secs := ParseNotes(notesMD)
	current := CurrentVersion()
	since, _ := cmd.Flags().GetString("since")
	var selected []section
	if cmd.Flags().Changed("since") {
		sv, err := parseSemver(since)
		if err != nil || since == "" {
			return fmt.Errorf("whatsnew: malformed --since value %q (want strict MAJOR.MINOR.PATCH[-PRERELEASE])", since)
		}
		_ = sv
		for _, s := range secs {
			sv2, err := parseSemver(s.Version)
			if err != nil {
				continue
			}
			if compareSemver(sv2, sv) > 0 {
				selected = append(selected, s)
			}
		}
	} else {
		matched := false
		if cv, err := parseSemver(current); err == nil {
			for _, s := range secs {
				if sv, err := parseSemver(s.Version); err == nil && compareSemver(sv, cv) == 0 {
					selected = append(selected, s)
					matched = true
				}
			}
		}
		if !matched {
			selected = secs
		}
	}
	if jf, _ := cmd.Flags().GetBool("json"); jf {
		type jsec struct {
			Version string `json:"version"`
			Notes   string `json:"notes"`
		}
		payload := struct {
			CurrentVersion string `json:"current_version"`
			Since          string `json:"since,omitempty"`
			Sections       []jsec `json:"sections"`
		}{CurrentVersion: current, Since: since, Sections: []jsec{}}
		for _, s := range selected {
			payload.Sections = append(payload.Sections, jsec(s))
		}
		b, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			return fmt.Errorf("whatsnew: %v", err)
		}
		fmt.Fprintln(cmd.OutOrStdout(), string(b))
		return nil
	}
	w := cmd.OutOrStdout()
	for i, s := range selected {
		if i > 0 {
			fmt.Fprintln(w)
		}
		fmt.Fprintf(w, "## %s\n\n", s.Version)
		fmt.Fprintln(w, s.Notes)
	}
	return nil
}

// StatePath is the notice state file path: the global data dir (the parent of
// the global config file), respecting RUSH_GLOBAL_DATA/RUSH_GLOBAL_DIR/XDG.
func StatePath() string {
	return filepath.Join(filepath.Dir(config.GlobalConfigData()), StateFileName)
}

// Register adds the whatsnew command to root and chains root's existing
// PersistentPreRunE so the first-run update notice runs before every command.
func Register(root *cobra.Command) {
	root.AddCommand(NewWhatsnewCmd())
	prev := root.PersistentPreRunE
	root.PersistentPreRunE = func(cmd *cobra.Command, args []string) error {
		if prev != nil {
			if err := prev(cmd, args); err != nil {
				return err
			}
		}
		MaybeNotice(cmd)
		return nil
	}
}

// MaybeNotice prints the one-time update notice on stderr when the stored
// state version differs from the running version. It never fails a command
// and never panics: all errors are ignored.
func MaybeNotice(cmd *cobra.Command) {
	maybeNotice(cmd, os.Args[1:], os.Getenv, StatePath(), os.MkdirAll, os.WriteFile, func(p string) ([]byte, error) { return os.ReadFile(p) })
}

type writeFileFn func(path string, data []byte, perm os.FileMode) error

func maybeNotice(
	cmd *cobra.Command, args []string,
	getenv func(string) string,
	statePath string,
	mkdirAll func(string, os.FileMode) error,
	writeFile writeFileFn,
	readFile func(string) ([]byte, error),
) {
	defer func() { _ = recover() }()
	if noticeSuppressed(cmd, args, getenv) {
		return
	}
	current := CurrentVersion()
	if current == "" {
		return
	}
	dir := filepath.Dir(statePath)
	_ = mkdirAll(dir, 0o700)
	stored, err := readFile(statePath)
	if err != nil || strings.TrimSpace(string(stored)) == "" {
		// Fresh install or first rollout: initialise silently.
		_ = writeFile(statePath, []byte(current+"\n"), 0o600)
		return
	}
	if strings.TrimSpace(string(stored)) == current {
		return
	}
	fmt.Fprintf(cmd.ErrOrStderr(), "rush was updated to %s, see `rush whatsnew`\n", current)
	_ = writeFile(statePath, []byte(current+"\n"), 0o600)
}

// noticeSuppressed is the testable seam for the suppression rules: agent env
// markers, a --json run, and the whatsnew command itself.
func noticeSuppressed(cmd *cobra.Command, args []string, getenv func(string) string) bool {
	for _, marker := range shell.RushEnvMarkers() {
		name, value, ok := strings.Cut(marker, "=")
		if ok && getenv(name) == value {
			return true
		}
	}
	if f := cmd.Flags().Lookup("json"); f != nil {
		if v, err := cmd.Flags().GetBool("json"); err == nil && v {
			return true
		}
	}
	for _, a := range args {
		if a == "--json" || a == "--json=true" || a == "--json=1" {
			return true
		}
	}
	return cmd.Name() == "whatsnew"
}
