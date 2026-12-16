//go:build windows

package machinelock

import (
	"testing"
	"time"
)

// TestProcessCreationUnixKnownFiletime pins the FILETIME→Unix conversion with
// literal ticks: 134,000,000,012,345,678 (100ns since 1601) minus the
// 116,444,736,000,000,000 epoch offset leaves 17,555,264,012,345,678,
// i.e. 1,755,526,401 seconds and a 234,567,800ns remainder. The seconds are
// split out explicitly so the nanosecond value stays far below int64 overflow.
func TestProcessCreationUnixKnownFiletime(t *testing.T) {
	orig := startKeyOf
	defer func() { startKeyOf = orig }()
	startKeyOf = func(int) (string, bool) { return "134000000012345678", true }

	got, ok := processCreationUnix(42)
	if !ok {
		t.Fatal("processCreationUnix = not ok, want ok")
	}
	want := time.Unix(1755526401, 234567800).UTC()
	if got.UTC() != want {
		t.Errorf("processCreationUnix = %v, want %v", got.UTC(), want)
	}
}

func TestProcessCreationUnixRejectsPreEpochAndBadKey(t *testing.T) {
	orig := startKeyOf
	defer func() { startKeyOf = orig }()

	startKeyOf = func(int) (string, bool) { return "42", true }
	if _, ok := processCreationUnix(1); ok {
		t.Error("pre-epoch ticks: ok = true, want false")
	}

	startKeyOf = func(int) (string, bool) { return "not-a-number", true }
	if _, ok := processCreationUnix(1); ok {
		t.Error("malformed start key: ok = true, want false")
	}

	startKeyOf = func(int) (string, bool) { return "", false }
	if _, ok := processCreationUnix(1); ok {
		t.Error("unreadable start key: ok = true, want false")
	}
}
