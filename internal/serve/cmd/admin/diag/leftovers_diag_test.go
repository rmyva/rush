package diag

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

type leftoverEntry struct {
	Path                string `json:"path"`
	Size                int64  `json:"size"`
	Mode                string `json:"mode"`
	ModifiedAfterBodyMs int64  `json:"modifiedAfterBodyMs"`
}

type leftoverReport struct {
	Test        string            `json:"test"`
	TempRoot    string            `json:"tempRoot"`
	RootLeft    bool              `json:"tempRootLeft"`
	Dirs        map[string]string `json:"dirs"`
	Leftovers   []leftoverEntry   `json:"leftovers"`
	Children    []string          `json:"childProcesses"`
	ProbeErrors []string          `json:"probeErrors,omitempty"`
	Goroutines  []string          `json:"goroutines"`
}

// reportLeftovers prints a [failure diagnostics] report when the test fails or
// t.TempDir's removal leaves its root behind (seen in CI: "directory not empty"
// on TestLogsPruneAuditDirUnreadable after every assertion passed). Call it
// before the first t.TempDir, so its cleanup runs after the removal. note
// labels a test directory in the report.
//
// What the fields tell apart: a goroutine writing late (modifiedAfterBodyMs,
// goroutines), a child process (childProcesses), a writer left by an earlier
// test through env-derived paths (dirs, goroutines), and an entry that simply
// cannot be removed (mode, a negative modifiedAfterBodyMs). File times are
// coarse: a few ms either side of zero says nothing. childProcesses needs /proc.
func reportLeftovers(t *testing.T) (note func(label, path string)) {
	t.Helper()
	dirs := map[string]string{}
	var root string
	var bodyEnd time.Time
	t.Cleanup(func() {
		_, statErr := os.Lstat(root)
		if statErr != nil && !t.Failed() {
			return
		}
		report := leftoverReport{Test: t.Name(), TempRoot: root, RootLeft: statErr == nil, Dirs: dirs}
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err == nil && path != root {
				var info fs.FileInfo
				if info, err = d.Info(); err == nil {
					rel, _ := filepath.Rel(root, path)
					report.Leftovers = append(report.Leftovers, leftoverEntry{
						Path: rel, Size: info.Size(), Mode: info.Mode().String(),
						ModifiedAfterBodyMs: info.ModTime().Sub(bodyEnd).Milliseconds(),
					})
				}
			}
			if err != nil && statErr == nil {
				report.ProbeErrors = append(report.ProbeErrors, err.Error())
			}
			return nil
		})
		var err error
		if report.Children, err = childProcesses(); err != nil {
			report.ProbeErrors = append(report.ProbeErrors, "children: "+err.Error())
		}
		buf := make([]byte, 1<<20)
		report.Goroutines = strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n")
		out, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Logf("[failure diagnostics] marshal: %v", err)
			return
		}
		t.Logf("[failure diagnostics] %s", out)
	})
	root = filepath.Dir(t.TempDir())
	// Registered after the removal, so it runs just before it.
	t.Cleanup(func() { bodyEnd = time.Now() })
	return func(label, path string) { dirs[label] = path }
}

// childProcesses lists this binary's live children; it needs /proc.
func childProcesses() ([]string, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	self := strconv.Itoa(os.Getpid())
	var out []string
	for _, e := range entries {
		dir := filepath.Join("/proc", e.Name())
		stat, err := os.ReadFile(filepath.Join(dir, "stat"))
		if err != nil {
			continue
		}
		// "pid (comm) state ppid ...": comm may hold spaces and parentheses.
		fields := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:]))
		if len(fields) < 2 || fields[1] != self {
			continue
		}
		cmdline, _ := os.ReadFile(filepath.Join(dir, "cmdline"))
		cwd, _ := os.Readlink(filepath.Join(dir, "cwd"))
		args := strings.ReplaceAll(strings.TrimRight(string(cmdline), "\x00"), "\x00", " ")
		out = append(out, e.Name()+" state="+fields[0]+" cwd="+cwd+" cmd="+args)
	}
	return out, nil
}
