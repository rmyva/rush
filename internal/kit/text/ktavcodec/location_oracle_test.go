package ktavcodec

// Survivor backstop for task #457: the minimum_end check and the
// location-comparison block inside assertExpectedLocation had
// surviving one-line mutants (a class-only runner). These unit tests
// drive assertExpectedLocation directly with synthetic *pure.Error
// values whose class matches the oracle but whose pinned line, span
// start, or span end (below minimum_end) mismatch, so any mutant that
// bypasses a location comparison or ignores minimum_end fails here.

import (
	"strconv"
	"testing"

	"github.com/ktav-lang/golang/pure"
)

// locationOracleJSON builds an invalid-fixture oracle body whose
// expected_location carries the given line/start and exactly one of
// end or minimum_end, mirroring the diagnostics09 fixture shape.
func locationOracleJSON(line, start int, tail string) []byte {
	return []byte(`{"class":"InvalidUtf8","expected_location":{` +
		`"line":` + strconv.Itoa(line) + `,"start":` + strconv.Itoa(start) + tail + `}}`)
}

// runLocationOracle drives assertExpectedLocation on a detached
// *testing.T (the helper's require calls FailNow/Goexit that
// goroutine, whose deferred close reports completion) and reports
// whether the helper flagged the synthetic error. The probe failure
// never leaks into the caller's test state.
func runLocationOracle(class string, got *pure.Error, src, raw []byte,
) (failed bool) {
	probe := &testing.T{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		assertExpectedLocation(probe, got, class, src, raw)
	}()
	<-done
	return probe.Failed()
}

// syntheticError builds a *pure.Error with the given location; the
// class always matches the oracle, so only location can fail it.
func syntheticError(line, start, end int, lineText string) *pure.Error {
	return &pure.Error{
		Class:    "InvalidUtf8",
		Line:     line,
		LineText: lineText,
		Span:     &pure.Span{Start: start, End: end},
	}
}

func TestAssertExpectedLocationAcceptsMatchingLocation(t *testing.T) {
	t.Parallel()
	src := []byte("k: v\n")
	raw := locationOracleJSON(1, 0, `,"minimum_end":4`)
	if runLocationOracle("InvalidUtf8",
		syntheticError(1, 0, 4, ""), src, raw) {
		t.Fatalf("a matching error must not be flagged")
	}
}

func TestAssertExpectedLocationRejectsWrongLocation(t *testing.T) {
	t.Parallel()
	src := []byte("k: v\n")
	cases := []struct {
		name string
		raw  []byte
		got  *pure.Error
	}{
		{
			name: "line mismatch",
			raw:  locationOracleJSON(1, 0, `,"minimum_end":4`),
			got:  syntheticError(2, 0, 4, ""),
		},
		{
			name: "span start mismatch",
			raw:  locationOracleJSON(1, 0, `,"minimum_end":4`),
			got:  syntheticError(1, 1, 4, ""),
		},
		{
			name: "exact span end mismatch",
			raw:  locationOracleJSON(1, 0, `,"end":4`),
			got:  syntheticError(1, 0, 3, ""),
		},
		{
			// The task #457 minimum_end survivor: span end below
			// minimum_end must be flagged, never tolerated.
			name: "span end below minimum_end",
			raw:  locationOracleJSON(1, 0, `,"minimum_end":4`),
			got:  syntheticError(1, 0, 3, ""),
		},
		{
			name: "null span",
			raw:  locationOracleJSON(1, 0, `,"minimum_end":4`),
			got:  &pure.Error{Class: "InvalidUtf8", Line: 1},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !runLocationOracle("InvalidUtf8", tc.got, src, tc.raw) {
				t.Fatalf("mismatching location was not flagged")
			}
		})
	}
}

func TestAssertExpectedLocationRejectsWrongLineText(t *testing.T) {
	t.Parallel()
	src := []byte("k: v\n")
	raw := locationOracleJSON(1, 0, `,"minimum_end":4`)
	got := syntheticError(1, 0, 4, "k: v")
	if !runLocationOracle("InvalidUtf8", got, src, raw) {
		t.Fatalf("InvalidUtf8 with non-null line_text was not flagged")
	}
}

// TestAssertInvalidOracleRejectsWrongLocation drives the full
// invalid-fixture entry point (assertInvalidOracle) on a detached
// *testing.T: the synthetic error's class matches expected_error but
// its span end falls below expected_location's minimum_end, so a
// mutant that compares only expected_error and returns before the
// assertExpectedLocation call is killed here rather than surviving
// behind the corpus-only caller.
func TestAssertInvalidOracleRejectsWrongLocation(t *testing.T) {
	t.Parallel()
	src := []byte("k: v\n")
	raw := []byte(`{"expected_error":"InvalidUtf8","expected_location":` +
		`{"line":1,"start":0,"minimum_end":4}}`)
	probe := &testing.T{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		assertInvalidOracle(probe, syntheticError(1, 0, 3, ""), src, raw)
	}()
	<-done
	if !probe.Failed() {
		t.Fatalf("assertInvalidOracle did not flag a location mismatch")
	}
}
