package modelkit

import (
	"log/slog"
	"slices"
	"testing"

	"github.com/PHPCraftdream/rush/internal/kit/dev/testguard"
)

// Revert-check: WorkerToolNames must return a fresh copy every call, so a
// caller mutating one returned slice can never corrupt the package-level
// table or another caller's result.
func TestWorkerToolNamesFreshCopy(t *testing.T) {
	want := WorkerToolNames()
	if len(want) == 0 {
		t.Fatal("WorkerToolNames returned an empty slice")
	}

	a := WorkerToolNames()
	b := WorkerToolNames()
	if &a[0] == &b[0] {
		t.Fatal("WorkerToolNames returned the same backing array twice")
	}

	a[0] = "MUTATED"
	if WorkerToolNames()[0] == "MUTATED" || b[0] == "MUTATED" {
		t.Fatal("mutating a returned slice leaked into another result")
	}
	if !slices.Equal(WorkerToolNames(), want) {
		t.Fatal("mutating a returned slice corrupted the package-level table")
	}
}

func TestWorkerToolNamesIncludeDeleteFiles(t *testing.T) {
	if !slices.Contains(WorkerToolNames(), "delete_files") {
		t.Fatalf("worker toolset missing delete_files: %v", WorkerToolNames())
	}
}

func TestMain(m *testing.M) {
	slog.SetLogLoggerLevel(slog.LevelError)
	testguard.Main(m)
}
