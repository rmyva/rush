package run

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// withStdin temporarily replaces os.Stdin for the duration of a test.
func withStdin(t *testing.T, f *os.File) {
	t.Helper()
	prev := os.Stdin
	os.Stdin = f
	t.Cleanup(func() { os.Stdin = prev })
}

// TestMaybePrependStdin_RegularFileReadsImmediately pins the unchanged
// `< file` behavior: a regular file is fully available immediately and
// must be read and prepended with no bound.
func TestMaybePrependStdin_RegularFileReadsImmediately(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "stdin-*.txt")
	require.NoError(t, err)
	_, err = f.WriteString("piped content")
	require.NoError(t, err)
	_, err = f.Seek(0, 0)
	require.NoError(t, err)
	t.Cleanup(func() { f.Close() })
	withStdin(t, f)

	got, err := MaybePrependStdin("the prompt")
	require.NoError(t, err)
	require.Equal(t, "piped content\n\nthe prompt", got)
}

// TestMaybePrependStdin_NamedPipeWithDataReadsIt confirms a `|` pipe that
// writes and closes promptly still gets prepended, same as before this
// change.
func TestMaybePrependStdin_NamedPipeWithDataReadsIt(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { r.Close() })
	withStdin(t, r)

	_, err = w.WriteString("piped content")
	require.NoError(t, err)
	require.NoError(t, w.Close())

	got, err := MaybePrependStdin("the prompt")
	require.NoError(t, err)
	require.Equal(t, "piped content\n\nthe prompt", got)
}

// TestMaybePrependStdin_NamedPipeNeverClosesDoesNotHang is the regression
// test for the incident that motivated this change: an operator (or a
// launcher script) invoked `rush run` with a positional prompt and no
// explicit `< file` redirect. stdin resolved to a dangling pipe — nothing
// written, never closed — and io.ReadAll blocked forever, well before
// --timeout's context deadline is even wired up, leaving the process
// alive with zero visible session for hours. maybePrependStdin must give
// up after the grace duration and proceed with just the original prompt
// instead of hanging.
func TestMaybePrependStdin_NamedPipeNeverClosesDoesNotHang(t *testing.T) {
	const grace = 50 * time.Millisecond

	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() {
		r.Close()
		w.Close() // never written to, never closed by the "writer" itself
	})
	withStdin(t, r)

	done := make(chan struct {
		got string
		err error
	}, 1)
	go func() {
		got, err := maybePrependStdin("the prompt", grace)
		done <- struct {
			got string
			err error
		}{got, err}
	}()

	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.Equal(t, "the prompt", res.got, "must fall back to the bare prompt, not hang or corrupt it")
	case <-time.After(2 * time.Second):
		t.Fatal("maybePrependStdin hung past the grace duration — it must never block indefinitely on a dangling pipe")
	}
}

// TestMaybePrependStdin_NamedPipeSlowCloseKeepsData is the regression test
// for the data-loss bug in the original stdinReadGrace fix (bea57a9b): that
// version raced io.ReadAll of the WHOLE stream against the grace duration,
// so a producer that wrote real data but took longer than the grace
// duration to close the pipe caused the timeout branch to fire — silently
// discarding every byte the still-running goroutine had already buffered,
// while logging the misleading "produced no data" message even though data
// existed. maybePrependStdin must now only bound the wait for the FIRST
// byte; once the producer proves it's alive, the data it already sent must
// survive even if the close is slow. Note the close here (200ms) is slower
// than the grace window (50ms), so this scenario genuinely goes through the
// idle-timeout-with-partial-data path — not a clean EOF — so per follow-up
// 1 the returned text carries the truncation marker; that's expected, not a
// regression: the data itself must still survive intact either way.
func TestMaybePrependStdin_NamedPipeSlowCloseKeepsData(t *testing.T) {
	const grace = 50 * time.Millisecond

	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { r.Close() })
	withStdin(t, r)

	const payload = "some real data written promptly, but the pipe stays open past the grace window"
	_, err = w.WriteString(payload)
	require.NoError(t, err)

	done := make(chan struct {
		got string
		err error
	}, 1)
	go func() {
		got, err := maybePrependStdin("the prompt", grace)
		done <- struct {
			got string
			err error
		}{got, err}
	}()

	// Give maybePrependStdin's first-byte read a chance to complete, then
	// wait well past the grace duration before closing — proving the write
	// already happened and was seen before the grace window expired, and
	// that the data is not discarded just because the pipe stayed open past
	// the grace window (it hits the idle-timeout branch, not a clean EOF).
	time.Sleep(200 * time.Millisecond)
	require.NoError(t, w.Close())

	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.True(t, strings.HasPrefix(res.got, payload),
			"data written before the grace window expired must not be silently discarded just because the pipe closed late")
		require.True(t, strings.HasSuffix(res.got, "\n\nthe prompt"),
			"the original prompt must still be appended at the end")
	case <-time.After(2 * time.Second):
		t.Fatal("maybePrependStdin hung waiting for EOF after already seeing data — it must read through to EOF once the producer proved it's alive")
	}
}

// TestMaybePrependStdin_NamedPipeGoesSilentAfterFirstByteDoesNotHang is the
// regression test for the bug @oh's review found in the previous fix
// (task #199 / commit 6e7e1dc6): that version bounded only the FIRST read
// against the grace duration, then read the rest of the stream to EOF with
// NO further timeout. A producer that writes some data and then goes silent
// forever — never sending more, never closing the pipe — proved that
// "no further timeout" reintroduced the exact indefinite hang the grace
// duration was created to prevent. maybePrependStdin must instead bound
// EVERY gap between chunks by the grace duration, so it always returns in
// bounded time (using the already-shrunk grace duration) with whatever
// partial data the producer already sent, never hanging just because the
// pipe itself never closes. Because this is a genuine truncation (the
// producer never signaled it was done), the returned text must also carry
// the truncation-warning marker for the model to see.
func TestMaybePrependStdin_NamedPipeGoesSilentAfterFirstByteDoesNotHang(t *testing.T) {
	const grace = 50 * time.Millisecond

	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() {
		r.Close()
		w.Close() // never closed by the "writer" itself — it just goes quiet
	})
	withStdin(t, r)

	const payload = "here is one chunk, then the producer never says another word and never closes"
	_, err = w.WriteString(payload)
	require.NoError(t, err)

	done := make(chan struct {
		got string
		err error
	}, 1)
	go func() {
		got, err := maybePrependStdin("the prompt", grace)
		done <- struct {
			got string
			err error
		}{got, err}
	}()

	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.True(t, strings.HasPrefix(res.got, payload),
			"must return the partial data already received once the producer goes idle, not hang forever waiting for more")
		require.True(t, strings.HasSuffix(res.got, "\n\nthe prompt"),
			"the original prompt must still be appended at the end")
		require.Contains(t, res.got, "truncated",
			"a partial read on the idle-timeout path must carry a truncation marker for the model to see")
	case <-time.After(2 * time.Second):
		t.Fatal("maybePrependStdin hung after receiving one chunk and then the producer going silent forever — the idle timeout must bound EVERY gap between chunks, not just the wait for the first byte")
	}
}

// TestMaybePrependStdin_NamedPipeIdleTimerResetsPerChunk proves the idle
// timeout genuinely resets on every chunk received, rather than being a
// single absolute deadline measured from the start of the read. The
// producer writes several bursts, each separated by a pause shorter than
// the grace duration, then closes. If the implementation used one deadline
// from the start instead of a true per-chunk idle reset, a long enough
// total elapsed time (sum of the pauses) would trip the grace window and
// truncate the data even though no individual gap ever exceeded it.
func TestMaybePrependStdin_NamedPipeIdleTimerResetsPerChunk(t *testing.T) {
	// Wide margins: each pause sits 650ms under the grace window, so a
	// loaded scheduler cannot stretch a gap past it (an 80ms pause against
	// a 150ms grace flaked under parallel test load), while the pauses still
	// sum past one grace window.
	const grace = time.Second
	const pause = 350 * time.Millisecond

	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { r.Close() })
	withStdin(t, r)

	done := make(chan struct {
		got string
		err error
	}, 1)
	go func() {
		got, err := maybePrependStdin("the prompt", grace)
		done <- struct {
			got string
			err error
		}{got, err}
	}()

	// Four bursts, each pause well under the grace duration, but together
	// spanning ~1.05s -- longer than a single grace window from the start
	// would allow, proving the timer resets per chunk.
	bursts := []string{"burst-one-", "burst-two-", "burst-three-", "burst-four"}
	for i, b := range bursts {
		if i > 0 {
			time.Sleep(pause)
		}
		_, err = w.WriteString(b)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	select {
	case res := <-done:
		require.NoError(t, res.err)
		require.Equal(t, strings.Join(bursts, "")+"\n\nthe prompt", res.got,
			"all bursts must survive: no individual gap between them exceeded the grace duration, so the idle timer must have reset each time")
	case <-time.After(10 * time.Second):
		t.Fatal("maybePrependStdin hung reading multiple bursts separated by pauses shorter than the grace duration")
	}
}

// TestMaybePrependStdin_IdleTimeoutTruncationCarriesNote is the regression
// test for task #220 follow-up 1: when the idle-timeout path returns partial
// stdin data (the producer went idle before EOF), the caller — usually a
// model, reading a `rush run` prompt fed non-interactively with stderr
// unwatched — has no way to know the "stdin" section might be an arbitrary
// mid-stream cut unless the returned text says so explicitly. This proves
// the idle-timeout path appends a clearly-worded, model-readable truncation
// marker to the returned string.
func TestMaybePrependStdin_IdleTimeoutTruncationCarriesNote(t *testing.T) {
	const grace = 50 * time.Millisecond

	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() {
		r.Close()
		w.Close()
	})
	withStdin(t, r)

	const payload = "partial data before the producer goes idle forever"
	_, err = w.WriteString(payload)
	require.NoError(t, err)

	got, err := maybePrependStdin("the prompt", grace)
	require.NoError(t, err)

	require.True(t, strings.HasPrefix(got, payload),
		"the partial data actually read must still be present")
	require.True(t, strings.HasSuffix(got, "\n\nthe prompt"),
		"the original prompt must still be appended at the end")
	require.Contains(t, got, "truncated",
		"the idle-timeout-with-partial-data path must carry an explicit truncation marker for the model to see")
	require.Contains(t, got, grace.String(),
		"the truncation marker should be concrete about the grace window that elapsed")
}

// TestStdinTruncationNote_WordingReflectsSuppliedReason is the regression
// test for the review finding that stdinTruncationNote's wording was
// hardcoded to describe idleness ("the producer went idle for over %s")
// even when called from the non-EOF-read-error branch of handleChunk, where
// the actual cause was a genuine I/O error unrelated to idle timing. This
// pins that the note text is driven entirely by the caller-supplied reason
// string, so the idle-timeout call site and the read-error call site each
// produce accurate, distinguishable wording instead of the read-error path
// wrongly claiming idleness.
func TestStdinTruncationNote_WordingReflectsSuppliedReason(t *testing.T) {
	idleNote := stdinTruncationNote("the producer went idle for over 3s", 42)
	require.Contains(t, idleNote, "idle", "the idle-timeout reason must be reflected verbatim in the note")
	require.NotContains(t, idleNote, "read error",
		"the idle-timeout note must not claim a read error occurred")

	readErr := errors.New("broken pipe")
	readErrReason := fmt.Sprintf("a read error occurred (%v)", readErr)
	errNote := stdinTruncationNote(readErrReason, 42)
	require.Contains(t, errNote, "read error", "the read-error reason must be reflected in the note")
	require.Contains(t, errNote, "broken pipe", "the actual underlying error must be visible in the note")
	require.NotContains(t, errNote, "went idle",
		"the read-error note must not falsely claim the producer went idle — the cause was an I/O error, not idle timing")
}

// TestMaybePrependStdin_CleanEOFHasNoTruncationNote is the companion
// negative case for TestMaybePrependStdin_IdleTimeoutTruncationCarriesNote:
// a clean EOF (the producer wrote data and then genuinely closed the pipe)
// is complete data, not a truncation, and must NOT carry the truncation
// marker — only the two idle-timeout/non-EOF-error partial-data paths are
// truncation risks.
func TestMaybePrependStdin_CleanEOFHasNoTruncationNote(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { r.Close() })
	withStdin(t, r)

	const payload = "complete data, cleanly closed"
	_, err = w.WriteString(payload)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	got, err := maybePrependStdin("the prompt", 3*time.Second)
	require.NoError(t, err)

	require.Equal(t, payload+"\n\nthe prompt", got,
		"clean EOF must return exactly the data plus prompt, with no truncation marker appended")
	require.NotContains(t, got, "truncated",
		"clean EOF is complete data, not a truncation — it must never carry the truncation marker")
}

// An earlier version of this file also had
// TestMaybePrependStdin_ChunkRacesTimeoutIsNotDropped, an end-to-end attempt
// to reproduce the follow-up 2 boundary race by sweeping a second write's
// timing across a band straddling grace and measuring the test's own
// wall-clock elapsed time. It was removed: verified flaky under repeated
// runs (2/15 failures with `-count=15 -race` in isolation, and again under
// full-package `-race` load) — NOT because the fix is wrong, but because the
// test's own timing assumption doesn't hold under scheduling contention.
// There is real, unaccounted latency between "test writes to the pipe" and
// "maybePrependStdin's internal select loop actually re-arms its
// time.After(grace) timer" (pipe write/read syscalls, goroutine scheduling,
// channel handoff) that the test's own start-to-write measurement cannot
// see — so a write the test believes landed comfortably inside the grace
// window can, under load, actually land after the internal timer already
// fired. That produces exactly the "elapsed < grace but chunk still lost"
// failures observed, indistinguishable from a real regression using this
// technique. Per this session's zero-tolerance-for-flaky-tests policy (see
// task #216), a test that cannot reliably distinguish "fix present" from
// "fix absent" under normal load has negative value — it does not stay in
// the suite. The exact simultaneous-readiness window this follow-up guards
// against is not deterministically reproducible with the tools available
// here; TestMaybePrependStdin_TimeoutDrainHelperHandlesBufferedChunk below,
// plus code-review confidence (the drain is a single, unambiguously correct
// non-blocking receive on a buffered channel), is what this suite relies on
// instead.

// TestMaybePrependStdin_DrainPendingChunkRetrievesBufferedChunk exercises the
// follow-up 2 drain-check logic by calling the actual production helper,
// drainPendingChunk, rather than a hand-rolled duplicate of its select
// statement (an earlier version of this test — flagged in review as
// tautological, since it only asserted Go's channel semantics and would
// have passed identically even if the drain check were deleted from
// maybePrependStdin's timeout branch — reimplemented the select inline
// instead of calling the helper). It proves that IF a chunk is sitting in a
// capacity-1 buffered channel (matching production: chunkCh is always
// created with capacity 1) at the moment the idle-timeout branch is
// entered, drainPendingChunk successfully retrieves it rather than treating
// the channel as empty. Because this calls the exact function
// maybePrependStdin's timeout branch calls, it would genuinely fail if the
// drain were ever accidentally removed or broken in a refactor — see the
// sibling TestMaybePrependStdin_DrainPendingChunkReportsEmptyChannel for the
// negative case.
func TestMaybePrependStdin_DrainPendingChunkRetrievesBufferedChunk(t *testing.T) {
	chunkCh := make(chan stdinChunkResult, 1)
	chunkCh <- stdinChunkResult{data: []byte("buffered chunk"), err: io.EOF}

	chunk, ok := drainPendingChunk(chunkCh)
	require.True(t, ok, "drainPendingChunk must report ok=true when a chunk is already buffered")
	require.Equal(t, []byte("buffered chunk"), chunk.data)
	require.ErrorIs(t, chunk.err, io.EOF)
}

// TestMaybePrependStdin_DrainPendingChunkReportsEmptyChannel is the negative
// companion: with nothing pending on chunkCh, drainPendingChunk must not
// block and must report ok=false, so maybePrependStdin's timeout branch
// correctly falls through to "genuinely idle" instead of waiting or
// fabricating a chunk.
func TestMaybePrependStdin_DrainPendingChunkReportsEmptyChannel(t *testing.T) {
	chunkCh := make(chan stdinChunkResult, 1)

	chunk, ok := drainPendingChunk(chunkCh)
	require.False(t, ok, "drainPendingChunk must report ok=false on an empty channel, not block or fabricate a chunk")
	require.Equal(t, stdinChunkResult{}, chunk, "the returned chunk must be the zero value when nothing was pending")
}

// The slot holder label is recorded in the machine-wide gate directory and in
// other runs' timeout messages: exactly these three shapes, never any
// argument text (the prompt).
func TestSlotHolderCommandExactLabels(t *testing.T) {
	t.Parallel()
	require.Equal(t, "rush run", slotHolderCommand("", ""))
	require.Equal(t, "rush run session=s1", slotHolderCommand("s1", ""))
	require.Equal(t, "rush run worktree=lane", slotHolderCommand("s1", "lane"))
}
