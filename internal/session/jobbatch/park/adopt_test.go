package park

// adopt_test.go -- ADOPT-A (#293): pure validator table. No database, no
// Runner: the validator under test is a pure function over detached
// values, so this table pins every distinct typed refusal plus input
// immutability.

import (
	"errors"
	"testing"
)

// adoptableBase is a complete, valid saved image: a settled post-Y waiting
// ask (uncharged, quiesced) at committed cursor 42, saved by epoch 3 with
// its epoch-local dispatch identifier and imported projection high-water.
func adoptableBase() SavedImage {
	a := chargedWaiting()
	a, _, _ = Transition(a, InputAck) // Y: unit returned, quiesced.
	img := ImageOf(a, "root-1", "node-1")
	img.Cursor = 42
	return SavedImage{
		Version: AdoptImageVersion, Image: img, Cursor: 42, Steps: 42, Epoch: 3,
		ClaimHostID: "host-a", DispatchID: "disp-1a", ProjectionSeq: 50,
	}
}

func TestValidateSavedImage(t *testing.T) {
	floor := AdoptFloor{Epoch: 2, Seq: 1, Projection: 40}
	cases := []struct {
		name  string
		mut   func(s *SavedImage)
		floor AdoptFloor
		want  error
	}{
		{name: "complete", mut: func(s *SavedImage) {}, floor: floor, want: nil},
		{name: "unknown_version", mut: func(s *SavedImage) { s.Version = AdoptImageVersion + 1 }, floor: floor, want: ErrUnknownVersion},
		{name: "unknown_version_zero", mut: func(s *SavedImage) { s.Version = 0 }, floor: floor, want: ErrUnknownVersion},
		{name: "missing_host", mut: func(s *SavedImage) { s.ClaimHostID = "" }, floor: floor, want: ErrMissingParts},
		{name: "missing_epoch", mut: func(s *SavedImage) { s.Epoch = 0 }, floor: floor, want: ErrMissingParts},
		{name: "missing_dispatch", mut: func(s *SavedImage) { s.DispatchID = "" }, floor: floor, want: ErrMissingParts},
		{name: "missing_root", mut: func(s *SavedImage) { s.Image.RootID = "" }, floor: floor, want: ErrMissingParts},
		{name: "missing_node", mut: func(s *SavedImage) { s.Image.NodeID = "" }, floor: floor, want: ErrMissingParts},
		{name: "no_attempt_all_zero", mut: func(s *SavedImage) {
			s.Image = Image{RootID: s.Image.RootID, NodeID: s.Image.NodeID, Cursor: s.Image.Cursor} // PhaseNone, no identity
		}, floor: AdoptFloor{}, want: ErrMissingParts},
		{name: "truncated", mut: func(s *SavedImage) {
			s.Image.Token, s.Image.QuestionToken, s.Image.Seq = 0, 0, 0
		}, floor: floor, want: ErrSavedImageCorrupt},
		{name: "corrupt_phase", mut: func(s *SavedImage) {
			s.Image.Charged, s.Image.Quiesced = false, false // W with neither charge nor settle.
		}, floor: floor, want: ErrSavedImageCorrupt},
		{name: "cursor_negative", mut: func(s *SavedImage) { s.Cursor = -1 }, floor: floor, want: ErrCursorOutside},
		// D2: the acceptance boundary is the DURABLE steps bound, not the
		// image's own cursor field. Beyond the bound is refused ...
		{name: "cursor_beyond_steps_bound", mut: func(s *SavedImage) { s.Cursor = s.Steps + 1 }, floor: floor, want: ErrCursorOutside},
		{name: "cursor_at_bound_edge_ok", mut: func(s *SavedImage) { s.Cursor = s.Steps }, floor: floor, want: nil},
		// ... and a stale/smaller Image.Cursor must NOT tighten the bound:
		// the persisted bound alone governs acceptance.
		{name: "image_cursor_below_bound_ignored", mut: func(s *SavedImage) { s.Image.Cursor = 1 }, floor: floor, want: nil},
		{name: "negative_steps_bound", mut: func(s *SavedImage) { s.Steps = -1 }, floor: floor, want: ErrCursorOutside},
		{name: "epoch_below_floor", mut: func(s *SavedImage) { s.Epoch = 1 }, floor: AdoptFloor{Epoch: 2, Seq: 1, Projection: 40}, want: ErrEpochBelowFloor},
		{name: "question_seq_below_floor", mut: func(s *SavedImage) { s.ProjectionSeq = 60 }, floor: AdoptFloor{Epoch: 2, Seq: 2, Projection: 40}, want: ErrSeqBelowFloor},
		// The reviewer's conflation case: the QUESTION sequence clears its
		// floor while the imported PROJECTION sequence is below the runner
		// floor -- must be refused with the DISTINCT projection refusal.
		{name: "projection_below_floor_question_high", mut: func(s *SavedImage) { s.ProjectionSeq = 10 }, floor: AdoptFloor{Epoch: 2, Seq: 1, Projection: 40}, want: ErrProjectionBelowFloor},
		// Both floors clear on their own terms, independently settable.
		{name: "floors_independent_ok", mut: func(s *SavedImage) { s.Image.Seq = 9 }, floor: AdoptFloor{Epoch: 2, Seq: 2, Projection: 50}, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := adoptableBase()
			tc.mut(&s)
			err := ValidateSavedImage(s, tc.floor)
			if !errors.Is(err, tc.want) {
				t.Fatalf("ValidateSavedImage: err=%v want %v", err, tc.want)
			}
			if tc.want != nil && err == tc.want {
				// distinct refusals must not collapse into one another
				for _, other := range []error{ErrUnknownVersion, ErrMissingParts, ErrSavedImageCorrupt, ErrCursorOutside, ErrEpochBelowFloor, ErrSeqBelowFloor, ErrProjectionBelowFloor} {
					if other != tc.want && errors.Is(err, other) {
						t.Fatalf("refusal %v also matches %v", err, other)
					}
				}
			}
		})
	}
}

// TestValidateSavedImageNeverMutatesInput pins the pure-value contract:
// each variant is actually applied to a fresh input, the expected verdict
// is asserted (so the variant is proven to matter), and validation must
// then leave the caller's value byte-identical.
func TestValidateSavedImageNeverMutatesInput(t *testing.T) {
	floor := AdoptFloor{Epoch: 2, Seq: 1}
	for _, tc := range []struct {
		name   string
		mutate func(s *SavedImage)
		want   error
	}{
		{name: "complete", mutate: func(s *SavedImage) {}, want: nil},
		{name: "unknown_version", mutate: func(s *SavedImage) { s.Version = 99 }, want: ErrUnknownVersion},
		{name: "corrupt", mutate: func(s *SavedImage) { s.Image.Seq = 0 }, want: ErrSavedImageCorrupt},
		{name: "cursor_outside", mutate: func(s *SavedImage) { s.Cursor = s.Steps + 5 }, want: ErrCursorOutside},
		{name: "epoch_floor", mutate: func(s *SavedImage) { s.Epoch = 1 }, want: ErrEpochBelowFloor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := adoptableBase()
			tc.mutate(&s)
			want := s // snapshot AFTER the variant is applied
			err := ValidateSavedImage(s, floor)
			if !errors.Is(err, tc.want) {
				t.Fatalf("variant %q: err=%v want %v (variant must matter)", tc.name, err, tc.want)
			}
			if s != want {
				t.Fatalf("variant %q: input mutated: %+v != %+v", tc.name, s, want)
			}
		})
	}
}
