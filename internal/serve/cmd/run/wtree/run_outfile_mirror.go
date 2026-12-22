// The --out/--err file mirror for `rush run`: the run's stdout and
// stderr keep flowing to the process's original streams while each
// chunk is also written live into the user-named files, so a plain
// file replaces `> file` shell redirection without losing console
// output. Same pipe-swap pattern as worktree_mirror.go.
package wtree

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

// outFileEnvelopeTailCapBytes caps the stderr tail kept for the
// synthesized empty-stdout envelope (same bound as the worktree one).
const outFileEnvelopeTailCapBytes = 2000

// outFileArchiveStampLayout is the UTC stamp embedded in archive names,
// matching the archive names run_worktree.go produces.
const outFileArchiveStampLayout = "20060102T150405.000000000Z"

// OutFiles is the --out/--err file mirror state.
type OutFiles struct {
	outPath, errPath string // Resolved absolute paths; "" = not requested.
	started          bool
	outFile, errFile *os.File
	prevStdout       *os.File
	prevStderr       *os.File
	outW, errW       *os.File
	outDone, errDone chan struct{}
	// Written only by the respective pump goroutine; read only after
	// its done channel closes.
	outBytes    int64
	outWriteErr error
	errWriteErr error
	errTail     *tailBuffer // Last outFileEnvelopeTailCapBytes of stderr, reused for the synthesized envelope.
}

// outFileSynthesizedEnvelope is the JSON record that replaces the out
// file when the run produced no stdout at all (same tags and field
// order as runWorktreeEnvelope in run_worktree.go).
type outFileSynthesizedEnvelope struct {
	ExitReason  string `json:"exit_reason"`
	ExitCode    int    `json:"exit_code"`
	StderrTail  string `json:"stderr_tail"`
	SessionID   string `json:"session_id"`
	Synthesized bool   `json:"synthesized"`
}

// getFlagString reads a string flag, treating a missing flag as empty so
// the resolver also works against bare test commands.
func getFlagString(cmd *cobra.Command, name string) string {
	v, err := cmd.Flags().GetString(name)
	if err != nil {
		return ""
	}
	return v
}

// resolveOutFilePath cleans a non-empty flag path against the
// invocation cwd. Pure: nothing is created or changed.
func resolveOutFilePath(raw string) (string, error) {
	if filepath.IsAbs(raw) {
		return filepath.Clean(raw), nil
	}
	cwd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("resolve %q against the current directory: %w", raw, err)
	}
	return filepath.Clean(filepath.Join(cwd, raw)), nil
}

// sameOutFilePath reports whether the two resolved paths name one file:
// cleaned-equal, or the same underlying file via os.SameFile, or
// equal case-insensitively on Windows.
func sameOutFilePath(a, b string) bool {
	if a == b {
		return true
	}
	ai, aErr := os.Stat(a)
	bi, bErr := os.Stat(b)
	if aErr == nil && bErr == nil && os.SameFile(ai, bi) {
		return true
	}
	if runtime.GOOS == "windows" && strings.EqualFold(a, b) {
		return true
	}
	return false
}

// archiveOutPath returns <dir>/<base>.<stamp><ext>, so .out files
// archive to <name>.<stamp>.out (matching rush result's detection).
func archiveOutPath(path, stamp string) string {
	ext := filepath.Ext(path)
	base := strings.TrimSuffix(filepath.Base(path), ext)
	return filepath.Join(filepath.Dir(path), base+"."+stamp+ext)
}

// validateOutFilePath checks one requested flag path: the target must
// not be an existing directory and its parent must already exist (rush
// does not create parent directories). Pure.
func validateOutFilePath(flagName, path string) error {
	if fi, err := os.Stat(path); err == nil {
		if fi.IsDir() {
			return fmt.Errorf("%s: %s is a directory", flagName, path)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("%s: stat %s: %w", flagName, path, err)
	}
	parent := filepath.Dir(path)
	if fi, err := os.Stat(parent); err != nil {
		return fmt.Errorf("%s: parent directory of %s does not exist (rush does not create parent directories): %w", flagName, path, err)
	} else if !fi.IsDir() {
		return fmt.Errorf("%s: parent directory of %s does not exist (rush does not create parent directories): %s is not a directory", flagName, path, parent)
	}
	return nil
}

// ResolveOutFiles validates the --out/--err flags purely: it resolves
// paths against the invocation cwd, refuses directories and missing
// parent directories, and refuses both flags naming the same file. It
// creates nothing and changes nothing; nil (nil error) means neither
// flag was requested.
func ResolveOutFiles(cmd *cobra.Command) (*OutFiles, error) {
	outRaw := strings.TrimSpace(getFlagString(cmd, "out"))
	errRaw := strings.TrimSpace(getFlagString(cmd, "err"))
	if outRaw == "" && errRaw == "" {
		return nil, nil
	}
	o := &OutFiles{}
	if outRaw != "" {
		p, err := resolveOutFilePath(outRaw)
		if err != nil {
			return nil, err
		}
		o.outPath = p
	}
	if errRaw != "" {
		p, err := resolveOutFilePath(errRaw)
		if err != nil {
			return nil, err
		}
		o.errPath = p
	}
	if o.outPath != "" {
		if err := validateOutFilePath("--out", o.outPath); err != nil {
			return nil, err
		}
	}
	if o.errPath != "" {
		if err := validateOutFilePath("--err", o.errPath); err != nil {
			return nil, err
		}
	}
	if o.outPath != "" && o.errPath != "" && sameOutFilePath(o.outPath, o.errPath) {
		return nil, fmt.Errorf("--out and --err must not name the same file (%s): both streams would interleave into the same file and the synthesized empty-stdout envelope could not leave stderr intact", o.outPath)
	}
	return o, nil
}

// openOutFile opens one mirror file with O_CREATE|O_WRONLY (no trunc),
// removing a file rush just created if the later open fails, so a
// failure never leaves a newly created empty file behind.
func (o *OutFiles) openOutFile(path string, existed bool) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		if !existed {
			_ = os.Remove(path)
		}
		return nil, err
	}
	return f, nil
}

// archivePreviousOut archives the existing out file's content to the
// timestamped archive name before truncation.
func (o *OutFiles) archivePreviousOut(path string) error {
	prev, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read previous --out content: %w", err)
	}
	arch := archiveOutPath(path, time.Now().UTC().Format(outFileArchiveStampLayout))
	f, err := os.OpenFile(arch, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("create archive %s: %w", arch, err)
	}
	if _, err := f.Write(prev); err != nil {
		_ = f.Close()
		_ = os.Remove(arch)
		return fmt.Errorf("write archive %s: %w", arch, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(arch)
		return fmt.Errorf("close archive %s: %w", arch, err)
	}
	return nil
}

// cleanupStartFailed rolls back a failed Start: it closes any opened
// mirror files and removes the paths Start itself created (those that
// did not exist before), so a failed Start leaves nothing behind.
func (o *OutFiles) cleanupStartFailed(outExisted, errExisted bool) {
	if o.outW != nil {
		os.Stdout = o.prevStdout
		_ = o.outW.Close()
		o.outW = nil
	}
	if o.errW != nil {
		os.Stderr = o.prevStderr
		_ = o.errW.Close()
		o.errW = nil
	}
	o.closeAllFiles()
	if o.outPath != "" && !outExisted {
		_ = os.Remove(o.outPath)
	}
	if o.errPath != "" && !errExisted {
		_ = os.Remove(o.errPath)
	}
}

// Start opens the requested files, archives previous --out content,
// truncates them to 0, and swaps os.Stdout/os.Stderr for pipes pumping
// each chunk into the original stream and the file. Nil-safe. On any
// failure after files were opened, the created files are removed and
// already-swapped streams restored before the error is returned.
func (o *OutFiles) Start() error {
	if o == nil {
		return nil
	}
	var outExisted, errExisted bool
	if o.outPath != "" {
		fi, statErr := os.Stat(o.outPath)
		outExisted = statErr == nil && !fi.IsDir()
		if outExisted {
			if err := o.archivePreviousOut(o.outPath); err != nil {
				return err
			}
		}
		f, err := o.openOutFile(o.outPath, outExisted)
		if err != nil {
			return fmt.Errorf("open --out %s: %w", o.outPath, err)
		}
		o.outFile = f
	}
	if o.errPath != "" {
		fi, statErr := os.Stat(o.errPath)
		errExisted = statErr == nil && !fi.IsDir()
		f, err := o.openOutFile(o.errPath, errExisted)
		if err != nil {
			o.cleanupStartFailed(outExisted, errExisted)
			return fmt.Errorf("open --err %s: %w", o.errPath, err)
		}
		o.errFile = f
	}
	for _, f := range []*os.File{o.outFile, o.errFile} {
		if f == nil {
			continue
		}
		if err := f.Truncate(0); err != nil {
			o.cleanupStartFailed(outExisted, errExisted)
			return fmt.Errorf("truncate mirror file: %w", err)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			o.cleanupStartFailed(outExisted, errExisted)
			return fmt.Errorf("seek mirror file: %w", err)
		}
	}

	o.errTail = nil
	if o.errPath != "" || o.outPath != "" {
		o.errTail = newTailBuffer(outFileEnvelopeTailCapBytes)
	}

	// Stdout mirror: only when --out is set.
	if o.outPath != "" {
		o.outDone = make(chan struct{})
		r, w, err := os.Pipe()
		if err != nil {
			o.cleanupStartFailed(outExisted, errExisted)
			return fmt.Errorf("mirroring stdout: os.Pipe failed: %w", err)
		}
		o.outW = w
		o.prevStdout = os.Stdout
		os.Stdout = w
		go o.pump(r, o.prevStdout, o.outFile, nil, o.outDone,
			&o.outBytes, &o.outWriteErr)
	}
	// Stderr mirror: with --err it writes the file; with only --out it
	// still observes stderr to fill the synthesized envelope's tail.
	if o.errPath != "" || o.outPath != "" {
		o.errDone = make(chan struct{})
		r, w, err := os.Pipe()
		if err != nil {
			o.cleanupStartFailed(outExisted, errExisted)
			return fmt.Errorf("mirroring stderr: os.Pipe failed: %w", err)
		}
		o.errW = w
		o.prevStderr = os.Stderr
		os.Stderr = w
		go o.pump(r, o.prevStderr, o.errFile, o.errTail, o.errDone,
			nil, &o.errWriteErr)
	}
	o.started = true
	return nil
}

// pump copies everything read from r into the original stream, the
// destination file (when non-nil), and the tail buffer (when non-nil),
// counting bytes written to dst and recording its first write error.
// Runs on its own goroutine and is the only writer of the fields its
// caller passes pointers to.
func (o *OutFiles) pump(r, orig, dst *os.File, tail *tailBuffer, done chan struct{},
	counter *int64, firstErr *error,
) {
	defer close(done)
	defer func() { _ = r.Close() }()
	buf := make([]byte, 32*1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if orig != nil {
				_, _ = orig.Write(chunk)
			}
			if dst != nil {
				_, werr := dst.Write(chunk)
				if werr != nil && *firstErr == nil {
					*firstErr = werr
				}
				if werr == nil && counter != nil {
					*counter += int64(n)
				}
			}
			if tail != nil {
				tail.Write(chunk)
			}
		}
		if err != nil {
			return
		}
	}
}

// closeAllFiles closes any opened mirror files.
func (o *OutFiles) closeAllFiles() {
	if o.outFile != nil {
		_ = o.outFile.Close()
		o.outFile = nil
	}
	if o.errFile != nil {
		_ = o.errFile.Close()
		o.errFile = nil
	}
}

// Finish drains the pumps, restores the original streams, closes the
// files, and on empty stdout replaces the out file with a synthesized
// envelope (same rule as run_worktree.go). Nil-safe.
func (o *OutFiles) Finish(sessionID, reason string, code int, codeKnown bool) {
	if o == nil || !o.started {
		return
	}
	// Close the pipe write ends first to unblock the pumps, then
	// restore exactly the streams that were swapped, immediately, so
	// later output is not lost. Only swapped streams are restored: with
	// only --err, prevStdout is nil and os.Stdout must be left alone.
	if o.outW != nil {
		_ = o.outW.Close()
		os.Stdout = o.prevStdout
		o.outW = nil
	}
	if o.errW != nil {
		_ = o.errW.Close()
		os.Stderr = o.prevStderr
		o.errW = nil
	}
	for _, pump := range []struct {
		name string
		done chan struct{}
	}{{"stdout", o.outDone}, {"stderr", o.errDone}} {
		if pump.done == nil {
			continue
		}
		select {
		case <-pump.done:
		case <-time.After(streamMirrorStopTimeout):
			fmt.Fprintf(os.Stderr, "warning: --out/--err mirror pump for %s did not exit within %s\n", pump.name, streamMirrorStopTimeout)
		}
	}
	if o.outWriteErr != nil {
		fmt.Fprintf(os.Stderr, "warning: writing --out mirror file %s: %v\n", o.outPath, o.outWriteErr)
	}
	if o.errWriteErr != nil {
		fmt.Fprintf(os.Stderr, "warning: writing --err mirror file %s: %v\n", o.errPath, o.errWriteErr)
	}
	if o.outFile != nil {
		if err := o.outFile.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "warning: closing --out mirror file %s: %v\n", o.outPath, err)
		}
		o.outFile = nil
	}
	if o.errFile != nil {
		if err := o.errFile.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "warning: closing --err mirror file %s: %v\n", o.errPath, err)
		}
		o.errFile = nil
	}
	// Empty stdout: replace the out file with a synthesized envelope.
	if o.outPath != "" && o.outBytes == 0 {
		tail := ""
		if o.errTail != nil {
			tail = string(o.errTail.Bytes())
		}
		if reason == "" {
			reason = "no_output"
		}
		exitCode := 0
		if codeKnown {
			exitCode = code
		}
		env, err := json.Marshal(outFileSynthesizedEnvelope{
			ExitReason:  reason,
			ExitCode:    exitCode,
			StderrTail:  tail,
			SessionID:   sessionID,
			Synthesized: true,
		})
		if err == nil {
			f, ferr := os.OpenFile(o.outPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
			if ferr == nil {
				_, ferr = f.Write(env)
				if cerr := f.Close(); ferr == nil {
					ferr = cerr
				}
			}
			err = ferr
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: writing synthesized envelope to %s: %v\n", o.outPath, err)
		}
	}
	o.started = false
}
