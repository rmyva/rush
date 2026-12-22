package logic

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// V2 name/needs validation with valid neighbors.
func TestV2NameAndNeedsValidation(t *testing.T) {
	cases := []struct {
		name, first string
		items       []Item
		code        string
		path        string
	}{
		{"empty-name", "empty id rejected", []Item{{Name: "", Needs: []string{""}}}, "unknown_need", "items[0].needs"},
		{"reserved-name", "reserved true rejected", []Item{{Name: "true"}}, "invalid_name", "items[0].id"},
		{"long-name", "65-byte name rejected", []Item{{Name: strings.Repeat("a", 65)}}, "invalid_name", "items[0].id"},
		{"digit-start", "name starting with digit rejected", []Item{{Name: "1a"}}, "invalid_name", "items[0].id"},
		{"dotted-name", "dotted name rejected", []Item{{Name: "a.b"}}, "invalid_name", "items[0].id"},
		{"duplicate-name", "duplicate sibling rejected", []Item{{Name: "a"}, {Name: "a"}}, "duplicate_name", "items[1].id"},
		{"self-need", "self need rejected", []Item{{Name: "a", Needs: []string{"a"}}}, "self_need", "items[0].needs"},
		{"unknown-need", "unknown need rejected", []Item{{Name: "a", Needs: []string{"ghost"}}}, "unknown_need", "items[0].needs"},
		{"duplicate-need", "repeated need rejected", []Item{{Name: "a"}, {Name: "b", Needs: []string{"a", "a"}}}, "duplicate_need", "items[1].needs"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Bind(tc.items, 0)
			wantDiag(t, err, tc.code, tc.path, -1)
		})
	}
	t.Run("neighbors-valid", func(t *testing.T) {
		// Mutation RC: reuse the exact needs slice given to Bind; the graph must
		// not alias it. After mutating the caller slice, the FIRST assertion
		// to fail would be g.Items[1].Needs[0] != "a" (aliasing), not valid
		// admission.
		needsA := []string{"a"}
		g, err := Bind([]Item{{Name: "a"}, {Name: "b", Needs: needsA}, {Name: "c", Needs: needsA}}, 0)
		if err != nil {
			t.Fatalf("first assertion: valid neighbors rejected: %v", err)
		}
		if len(g.Edges) != 2 {
			t.Fatalf("first assertion: want 2 edges, got %v", g.Edges)
		}
		needsA[0] = "mutated"
		if g.Items[1].Needs[0] != "a" {
			t.Fatalf("first assertion: shared needs slice aliased: %q", g.Items[1].Needs[0])
		}
	})
	// RC mutation (family: needs contract): renaming the diagnostic family
	// or skipping the pre-copy empty check — first assertion: Bind([]Item{{Name:
	// "a", Needs: []string{}}}) must be rejected.
	t.Run("explicit-empty-needs-rejected", func(t *testing.T) {
		// Design §2: needs is a nonempty array when present. Go's nil vs empty
		// distinction is observable on the Bind API, so an explicitly empty
		// (non-nil, len==0) slice is rejected with its own typed diagnostic;
		// nil stays "absent".
		_, err := Bind([]Item{{Name: "a", Needs: []string{}}}, 0)
		wantDiag(t, err, "invalid_needs_empty", "items[0].needs", -1)
		if _, err := Bind([]Item{{Name: "a"}}, 0); err != nil { // nil stays absent
			t.Fatalf("first assertion: nil needs must stay absent: %v", err)
		}
	})
}

// V4 graph: explicit/sequential edges, dedupe, acyclic forward control.
// RC mutation (family: edge kinds): flipping the sort key or edge dedupe —
// first assertion: the 3-item fixture's exact edge slice mismatch.
func TestV4EdgesAndForwardAcyclic(t *testing.T) {
	g, err := Bind([]Item{
		{Name: "source", Sequential: true},
		{Name: "mid"},
		{Name: "sink", Needs: []string{"source"}},
	}, 0)
	if err != nil {
		t.Fatalf("first assertion: forward acyclic control rejected: %v", err)
	}
	want := []Edge{{From: 0, To: 1, Kind: "order"}, {From: 0, To: 2, Kind: "needs"}}
	if !reflect.DeepEqual(g.Edges, want) {
		t.Fatalf("edges %v, want %v", g.Edges, want)
	}
	if !reflect.DeepEqual(g.Order, []int{0, 1, 2}) {
		t.Fatalf("order %v", g.Order)
	}
	t.Run("dedupe-sequential-and-need", func(t *testing.T) {
		g, err := Bind([]Item{{Name: "a", Sequential: true}, {Name: "b", Needs: []string{"a"}}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(g.Edges) != 1 || g.Edges[0].Kind != "needs+order" {
			t.Fatalf("first assertion: repeated pair must count once, got %v", g.Edges)
		}
	})
}

// V4 cycles: direct, transitive, through an anonymous intervening child under
// a sequential parent, and a static-false branch. Witness is deterministic.
// RC mutation (family: cycle witness): changing the DFS start/order rule —
// first assertion: witness string != expected per case.
func TestV4CycleWitnessDeterministic(t *testing.T) {
	cases := []struct {
		name, first string
		items       []Item
		witness     string
	}{
		{"direct-two", "2-cycle rejected", []Item{{Name: "a", Needs: []string{"b"}}, {Name: "b", Needs: []string{"a"}}}, "a->b->a"},
		{"transitive-three", "3-cycle rejected", []Item{{Name: "a", Needs: []string{"c"}}, {Name: "b", Needs: []string{"a"}}, {Name: "c", Needs: []string{"b"}}}, "a->b->c->a"},
		{"sequential-anonymous", "cycle through anonymous intervening child", []Item{{Name: "a", Needs: []string{"c"}, Sequential: true}, {Name: "", Sequential: true}, {Name: "c"}}, "a->item[1]->c->a"},
		{"static-false-branch", "false if cannot excuse a cycle", []Item{{Name: "a", Needs: []string{"b"}, If: s("false")}, {Name: "b", Needs: []string{"a"}}}, "a->b->a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Bind(tc.items, 0)
			d := wantDiag(t, err, "dependency_cycle", "items", 0) // cycle witness lives in Feature; graph errors carry offset 0
			if d.Feature != tc.witness {
				t.Fatalf("first assertion (%s): witness %q, want %q", tc.first, d.Feature, tc.witness)
			}
		})
	}
	// Ascending-index DFS must find the real cycle even when the smallest
	// residual vertex is acyclic downstream (no residual outgoing edge),
	// which previously panicked indexing an empty adjacency slice.
	t.Run("residual-downstream-vertex-no-panic", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic building cycle witness: %v", r)
			}
		}()
		// item0 needs item2, item1 needs item2, item2 needs item1: the
		// smallest residual index 0 is downstream-only; the cycle is 1<->2.
		_, err := Bind([]Item{
			{Name: "a", Needs: []string{"c"}},
			{Name: "b", Needs: []string{"c"}},
			{Name: "c", Needs: []string{"b"}},
		}, 0)
		d := wantDiag(t, err, "dependency_cycle", "items", 0) // graph errors carry offset 0
		if d.Feature != "b->c->b" {
			t.Fatalf("first assertion: witness %q, want b->c->b", d.Feature)
		}
	})
}

// Determinism: identical inputs yield identical graphs across repeated runs
// and permuted needs order.
func TestV4DeterministicOrderAcrossPermutations(t *testing.T) {
	var ref *Graph
	for run := 0; run < 2; run++ {
		for _, perm := range [][]string{{"a", "b"}, {"b", "a"}} {
			gg, err := Bind([]Item{
				{Name: "a"},
				{Name: "b"},
				{Name: "c", Needs: perm},
				{Name: "d", Needs: perm},
			}, 0)
			if err != nil {
				t.Fatalf("first assertion: permutation %v rejected: %v", perm, err)
			}
			if ref == nil {
				ref = gg
				continue
			}
			if !reflect.DeepEqual(ref.Edges, gg.Edges) || !reflect.DeepEqual(ref.Order, gg.Order) ||
				!reflect.DeepEqual(ref.Dependents, gg.Dependents) {
				t.Fatalf("graph not deterministic under needs permutation")
			}
		}
	}
}

// Reverse dependents and dirty-edge/closure API are deterministic and sorted.
// RC mutation (family: dirty index): returning Dependents unsorted or
// unguarded — first assertion: DependentsOf(0) != [1 3].
func TestDirtyIndexAndClosure(t *testing.T) {
	g, err := Bind([]Item{
		{Name: "a"},
		{Name: "b", Needs: []string{"a"}},
		{Name: "c", Needs: []string{"b"}},
		{Name: "d", Needs: []string{"a"}},
		{Name: "e"},
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("dependents-of", func(t *testing.T) {
		got := g.DependentsOf(0)
		if !reflect.DeepEqual(got, []int{1, 3}) {
			t.Fatalf("first assertion: got %v, want [1 3]", got)
		}
	})
	t.Run("dirty-edges", func(t *testing.T) {
		edges := g.DirtyEdges(0)
		if len(edges) != 2 || edges[0].To != 1 || edges[1].To != 3 {
			t.Fatalf("first assertion: got %v", edges)
		}
	})
	t.Run("closure-transitive", func(t *testing.T) {
		got := g.DirtyClosure([]int{0})
		if !reflect.DeepEqual(got, []int{0, 1, 2, 3}) {
			t.Fatalf("first assertion: got %v, want [0 1 2 3]", got)
		}
	})
}

// Bind compiles and type-checks every If against the item's direct needs and
// returns graph-owned Programs; no needs + no if is a nil gate.
// RC mutation (family: gating): inverting the implicit guard rule —
// first assertion: join program outcome != Skip/needs_not_successful.
func TestBindCompilesProgramsAndGate(t *testing.T) {
	src := "failure() && needs.build.result == 'failed'"
	g, err := Bind([]Item{
		{Name: "build"},
		{Name: "join", Needs: []string{"build"}},
		{Name: "diagnose", Needs: []string{"build"}, If: &src},
		{Name: "report", Needs: []string{"join", "diagnose"}, If: s("always()")},
		{Name: "gateless"},
	}, 0)
	if err != nil {
		t.Fatalf("first assertion: valid join graph rejected: %v", err)
	}
	if g.Programs[4] != nil {
		t.Fatal("first assertion: no needs + no if must be a nil (no gate) program")
	}
	facts := map[string]StatusValue{"build": Failed, "join": Skipped, "diagnose": Completed}
	if got := g.Programs[2].Evaluate(facts); got.Outcome != Ready {
		t.Fatalf("first assertion: diagnose must run on failure, got %#v", got)
	}
	if got := g.Programs[1].Evaluate(facts); got.Outcome != Skip || got.Reason != "needs_not_successful" {
		t.Fatalf("first assertion: join must skip, got %#v", got)
	}
	if got := g.Programs[3].Evaluate(nil); got.Outcome != Pending {
		t.Fatalf("first assertion: report with unstarted needs must wait, got %#v", got)
	}
	t.Run("bind-rejects-bad-expression", func(t *testing.T) {
		_, err := Bind([]Item{{Name: "a"}, {Name: "b", Path: "items[1].b", Needs: []string{"a"}, If: s("1")}}, 0)
		wantDiag(t, err, "type_boolean_required", "items[1].b.if", -1)
	})
	t.Run("bind-rejects-expression-on-path", func(t *testing.T) {
		_, err := Bind([]Item{{Name: "a"}, {Name: "b", Path: "items[1].b", Needs: []string{"a"}, If: s("needs.ghost.result == 'completed'")}}, 0)
		d := wantDiag(t, err, "unknown_need", "items[1].b.if", -1)
		if d.Feature != "needs.ghost" {
			t.Fatalf("first assertion: feature %q, want needs.ghost", d.Feature)
		}
	})
	t.Run("deep-copy-input", func(t *testing.T) {
		needs := []string{"a"}
		items := []Item{{Name: "a"}, {Name: "b", Needs: needs}}
		g, err := Bind(items, 0)
		if err != nil {
			t.Fatal(err)
		}
		needs[0] = "mutated"
		items[1].Needs[0] = "mutated"
		if g.Items[1].Needs[0] != "a" {
			t.Fatalf("first assertion: shallow copy observed: %q", g.Items[1].Needs[0])
		}
	})
	t.Run("deep-copy-if-string", func(t *testing.T) {
		src := "true"
		items := []Item{{Name: "a", If: &src}}
		g, err := Bind(items, 0)
		if err != nil {
			t.Fatal(err)
		}
		src = "mutated"
		*items[0].If = "mutated"
		bound := *g.Items[0].If
		if bound != "true" {
			t.Fatalf("first assertion: If not snapshot-cloned: %q", bound)
		}
		if g.Programs[0] == nil || g.Programs[0].Evaluate(nil).Outcome != Ready {
			t.Fatal("first assertion: bound program must still evaluate the original expression")
		}
	})
	// DirtyClosure must range-check popped vertices: negative or oversized
	// indices are ignored, never indexed into Dependents.
	t.Run("closure-invalid-source-indices", func(t *testing.T) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic on invalid source indices: %v", r)
			}
		}()
		if got := g.DirtyClosure([]int{-1, len(g.Items) + 100, 1 << 30}); len(got) != 0 {
			t.Fatalf("first assertion: invalid sources must be ignored, got %v", got)
		}
		if got := g.DirtyClosure([]int{-1, 0}); !reflect.DeepEqual(got, []int{0, 1, 2, 3}) {
			t.Fatalf("first assertion: mixed sources got %v, want [0 1 2 3]", got)
		}
	})
}

// B1 graph dimensions: items, per-item needs already covered in logic_test;
// here edges and cumulative definition bytes at exact boundaries.
// RC mutation (family: limits): raising/lowering any ceiling constant —
// first assertion: the exact-ceiling fixture must be accepted and one
// past it rejected (edges, items and definition-bytes subtests each).
func TestB1GraphBoundaries(t *testing.T) {
	t.Run("items", func(t *testing.T) {
		// The design ceiling is pinned (256) so a production MaxItems
		// mutation is red at the exact boundary: exact-limit acceptance or
		// one-over rejection is the first failing assertion.
		const ceiling = 256
		if MaxItems != ceiling {
			t.Fatalf("first assertion: MaxItems mutated: %d, want %d", MaxItems, ceiling)
		}
		for _, n := range []int{ceiling - 1, ceiling, ceiling + 1} {
			items := make([]Item, n)
			_, err := Bind(items, 0)
			if want := n > ceiling; (err != nil) != want {
				t.Fatalf("first assertion: items=%d err=%v want=%v", n, err, want)
			}
		}
	})
	t.Run("edges", func(t *testing.T) {
		// Design ceilings pinned: a MaxEdges or MaxNeeds mutation must be
		// red before any fixture is generated.
		const pinEdges, pinNeeds = 1024, 32
		if MaxEdges != pinEdges || MaxNeeds != pinNeeds {
			t.Fatalf("first assertion: ceilings mutated: MaxEdges=%d MaxNeeds=%d, want %d/%d", MaxEdges, MaxNeeds, pinEdges, pinNeeds)
		}
		// Fixtures are generated from the production/design limits (MaxEdges,
		// MaxNeeds); the generator's own edge count is asserted before Bind so
		// a miscounted fixture cannot silently pass — including the
		// over-limit fixture. RC mutation (family: edge limits): deriving fan
		// from anything but MaxNeeds or dropping a fixture count check —
		// first assertion: generator edge count != wanted.
		for _, want := range []int{MaxEdges - 1, MaxEdges, MaxEdges + 1} {
			items := exactEdges(want)
			if got := edgeCount(items); got != want {
				t.Fatalf("first assertion: generator built %d distinct edges, want %d", got, want)
			}
		}
		cases := []struct {
			name  string
			items []Item
			over  bool
		}{
			{"limit-1", exactEdges(MaxEdges - 1), false},
			{"limit", exactEdges(MaxEdges), false},
			{"limit+1", overEdges(MaxEdges), true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				// The over-limit fixture's own edge count is asserted too, so
				// a miscounted generator cannot produce a vacuous rejection.
				if tc.over {
					if got := edgeCount(tc.items); got != MaxEdges+1 {
						t.Fatalf("first assertion: over fixture built %d edges, want %d", got, MaxEdges+1)
					}
				}
				_, err := Bind(tc.items, 0)
				if tc.over {
					wantDiag(t, err, "limit_edges", "items", -1)
					return
				}
				if err != nil {
					t.Fatalf("first assertion: exact-edge graph rejected: %v", err)
				}
			})
		}
	})
	t.Run("definition-bytes", func(t *testing.T) {
		for _, n := range []int{MaxDefinitionBytes - 1, MaxDefinitionBytes, MaxDefinitionBytes + 1} {
			_, err := Bind(nil, n)
			if want := n > MaxDefinitionBytes; (err != nil) != want {
				t.Fatalf("first assertion: bytes=%d err=%v want=%v", n, err, want)
			}
		}
	})
	// Bind must measure the submitted definitions' own exact compact-JSON
	// wire bytes instead of trusting the caller's cumulative count. The
	// predicate is a bool expression (every Item.If must be bool) of
	// controlled length: "true" + trailing ASCII spaces, 2027 bytes total.
	// 128 such items fit the 256KiB ceiling under the exact wire accounting
	// (document JSON overhead included); 129 exceed it. Total fixture memory
	// stays ~0.5 MiB. First assertion to fail would be "the 128-item case
	// must be accepted". Mutation RC: the caller keeps ownership of every If
	// string; Bind snapshots them.
	t.Run("definition-bytes-measured", func(t *testing.T) {
		// Exact-boundary fixture derived from MaxDefinitionBytes: 128 legal
		// bool predicates (a "true" literal padded with trailing spaces to a
		// per-item length) sized so the measured wire document is EXACTLY
		// the ceiling. The base minimal-length document is measured first;
		// the leftover bytes are distributed evenly with the remainder on
		// the first predicate. First assertion: the produced length must
		// equal the ceiling and Bind must accept it; one extra space must
		// measure ceiling+1 and be rejected. Total fixture memory stays
		// well under 1 MiB.
		const n = 128
		base := make([]Item, n)
		for i := range base {
			base[i] = Item{Name: fmt.Sprintf("x%d", i), If: s("true")}
		}
		minBytes, st := definitionDocBytes(base)
		if st != wireOK {
			t.Fatalf("first assertion: base measurement failed (st=%v)", st)
		}
		per := (MaxDefinitionBytes - minBytes) / n
		rem := (MaxDefinitionBytes - minBytes) % n
		build := func(extra int) []Item {
			items := make([]Item, n)
			for i := range items {
				length := 4 + per // "true" plus padding
				if i < rem {
					length++
				}
				if i == 0 {
					length += extra
				}
				src := "true" + strings.Repeat(" ", length-4)
				items[i] = Item{Name: fmt.Sprintf("x%d", i), If: &src}
			}
			return items
		}
		items := build(0)
		measured, st := definitionDocBytes(items)
		if st != wireOK || measured != MaxDefinitionBytes {
			t.Fatalf("first assertion: measured %d (st=%v), want exactly %d", measured, st, MaxDefinitionBytes)
		}
		if _, err := Bind(items, 0); err != nil {
			t.Fatalf("first assertion: exact-ceiling fixture rejected: %v", err)
		}
		over := build(1)
		// definitionDocBytes refuses past the ceiling (it returns 0 and
		// wireTooLarge), so the over-size is measured by the independent
		// reference encoder.
		if got := len(refDefinitionJSON(t, over)); got != MaxDefinitionBytes+1 {
			t.Fatalf("first assertion: over fixture measured %d, want exactly %d", got, MaxDefinitionBytes+1)
		}
		_, err := Bind(over, 0)
		wantDiag(t, err, "limit_definition_bytes", "items", -1)
		// Separate over-limit case: 129 near-2KiB predicates (~263KiB)
		// exceed the ceiling without any huge generator.
		pred := "true" + strings.Repeat(" ", 2027-4)
		build129 := func(m int) []Item {
			items := make([]Item, m)
			for i := range items {
				src := pred
				items[i] = Item{Name: fmt.Sprintf("x%d", i), If: &src}
			}
			return items
		}
		if _, err := Bind(build129(129), 0); err == nil {
			t.Fatal("first assertion: 129 near-2KiB predicates must be rejected")
		}
		// The engine path (jobbatch.logicDefinitionBytes + logicItemOf)
		// charges only Name + every Needs entry + the explicit If source as
		// its cumulative budget, then Bind re-measures the full versioned
		// wire document. 128 legal ~2KiB If strings with names and needs fit
		// that raw accounting (128×(7+1984)+127×7 = 255,737 < 262,144), yet
		// the per-item JSON overhead (~60 bytes each) pushes the measured
		// wire over MaxDefinitionBytes, so the submission must be rejected
		// with limit_definition_bytes even at a cumulative budget that fits.
		// First assertion pins the exact cumulative arithmetic; a mutation
		// that stops charging names, needs or the wire envelope flips the
		// acceptance. The pure binder here is the same code the engine's
		// Submit rejection runs; the engine wraps the Diagnostic in
		// ErrInvalidSpec (import cycle forbids testing that from this
		// package).
		leaf := func(i, ifLen int) Item {
			name := fmt.Sprintf("leaf%03d", i)
			src := "true" + strings.Repeat(" ", ifLen-4)
			if i == 0 {
				return Item{Name: name, If: &src}
			}
			return Item{Name: name, Needs: []string{fmt.Sprintf("leaf%03d", i-1)}, If: &src}
		}
		fleet := make([]Item, 128)
		cum := 0
		for i := range fleet {
			fleet[i] = leaf(i, 1984)
			cum += len(fleet[i].Name) + len(*fleet[i].If)
			if i > 0 {
				cum += 7 // one needs entry
			}
		}
		if cum > MaxDefinitionBytes {
			t.Fatalf("first assertion: raw engine accounting %d already exceeds ceiling %d", cum, MaxDefinitionBytes)
		}
		_, err = Bind(fleet, cum)
		wantDiag(t, err, "limit_definition_bytes", "items", -1)
		// The same accounting with full 2KiB If strings exceeds the ceiling
		// on the cumulative check alone (128*2048 = 262,144 exactly, plus
		// names and needs), matching the engine's logicDefinitionBytes
		// rejection before any wire measurement.
		cum2 := 0
		for i := range fleet {
			fleet[i] = leaf(i, 2048)
			cum2 += len(fleet[i].Name) + len(*fleet[i].If)
			if i > 0 {
				cum2 += 7
			}
		}
		if cum2 <= MaxDefinitionBytes {
			t.Fatalf("first assertion: full-2KiB accounting %d must exceed ceiling %d", cum2, MaxDefinitionBytes)
		}
		_, err = Bind(fleet, cum2)
		wantDiag(t, err, "limit_definition_bytes", "items", -1)
	})
	// Empty definitions are zero bytes: nothing is charged against the
	// budget, not even the versioned envelope. RC mutation (family:
	// definition wire): charging the envelope for nil/empty items — first
	// assertion: definitionDocBytes(nil) must be (0, wireOK).
	t.Run("definition-bytes-empty", func(t *testing.T) {
		if got, st := definitionDocBytes(nil); got != 0 || st != wireOK {
			t.Fatalf("first assertion: nil items measured %d (st=%v), want 0/wireOK", got, st)
		}
		if got, st := definitionDocBytes([]Item{}); got != 0 || st != wireOK {
			t.Fatalf("first assertion: empty items measured %d (st=%v), want 0/wireOK", got, st)
		}
		if _, err := Bind(nil, MaxDefinitionBytes-1); err != nil {
			t.Fatalf("first assertion: nil items at ceiling-1 cumulative rejected: %v", err)
		}
	})
	// Cumulative Add semantics: the passed value counts as prior usage and
	// Bind adds the exact measured current definitions; exact boundary at
	// limit - measured accepts and one byte more rejects. The measurement
	// comes from definitionDocBytes, the package's versioned wire contract
	// (byte-exact against the reference encoder below).
	t.Run("definition-bytes-add-boundary", func(t *testing.T) {
		item := Item{Name: "a", If: s("true")}
		measured, st := definitionDocBytes([]Item{item})
		if st != wireOK {
			t.Fatal("first assertion: reference measurement failed")
		}
		if _, err := Bind([]Item{item}, MaxDefinitionBytes-measured); err != nil {
			t.Fatalf("first assertion: exact cumulative fit rejected: %v", err)
		}
		_, err := Bind([]Item{item}, MaxDefinitionBytes-measured+1)
		wantDiag(t, err, "limit_definition_bytes", "items", -1)
	})
	// The internal byte counter must exactly match the bytes a reference
	// encoding/json Encoder (compact, HTML escaping disabled) emits for the
	// versioned wire shape — including quote/escape bytes and the fixed
	// structure/field names. RC mutation (family: definition wire): any
	// change to the shape or the escaper — first assertion: counter length
	// != reference length. UNVERIFIED against the design plan itself, which
	// does not pin the wire punctuation; the declared shape here is the
	// package's own versioned contract.
	t.Run("definition-bytes-reference-encoding", func(t *testing.T) {
		// The If fixture must be a legal boolean predicate: literal
		// equality of two identical single-quoted strings carrying the
		// JSON-escape stress characters — a double quote, an escaped
		// backslash, raw backspace (\b) and form feed (\f) controls and
		// the U+2028/U+2029 separators. encoding/json escapes backspace
		// and form feed as the two-byte sequences \b and \f, so the
		// reference comparison pins jsonStrLen's byte budget for them.
		quote := `'a"b\\c` + "\bd\f\u2028e\u2029" + `' == 'a"b\\c` + "\bd\f\u2028e\u2029" + `'`
		items := []Item{
			{Name: "plain"},
			{Name: "seq", Sequential: true},
			{Name: "needs", Needs: []string{"plain", "seq"}},
			{Name: "esc", If: &quote},
			{Name: "all", Needs: []string{"plain"}, If: s("true"), Sequential: true},
		}
		want := refDefinitionJSON(t, items)
		n, st := definitionDocBytes(items)
		if st != wireOK || n != len(want) {
			t.Fatalf("first assertion: counter %d (st=%v) != reference %d bytes %q", n, st, len(want), want)
		}
		// Full-shape check, not just length: the multi-item document must
		// be one comma-separated items array inside the fixed envelope.
		if got := strings.Count(string(want), `{"id":`); got != len(items) {
			t.Fatalf("first assertion: reference shape has %d item objects, want %d", got, len(items))
		}
		if got := strings.Count(string(want), "},{"); got != len(items)-1 {
			t.Fatalf("first assertion: reference shape has %d item separators, want %d", got, len(items)-1)
		}
		if !strings.HasPrefix(string(want), definitionWirePrefix) || !strings.HasSuffix(string(want), definitionWireSuffix) {
			t.Fatal("first assertion: reference shape lacks the versioned wire envelope")
		}
		// Bind compiles every predicate, and the lexer rejects raw control
		// bytes, so the cumulative guard is checked on a legal twin of the
		// definition (the control bytes stay in the encoder-only check above).
		legalQuote := `'a"b\\c' == 'a"b\\c'`
		legal := append([]Item(nil), items...)
		legal[3].If = &legalQuote
		ln, lst := definitionDocBytes(legal)
		if lst != wireOK || ln != len(refDefinitionJSON(t, legal)) {
			t.Fatalf("first assertion: legal twin counter %d (st=%v) != reference %d", ln, lst, len(refDefinitionJSON(t, legal)))
		}
		// Cumulative guard uses the same exact measurement.
		if _, err := Bind(legal, MaxDefinitionBytes-ln); err != nil {
			t.Fatalf("first assertion: exact cumulative fit rejected: %v", err)
		}
		_, err := Bind(legal, MaxDefinitionBytes-ln+1)
		wantDiag(t, err, "limit_definition_bytes", "items", -1)
	})
	// Invalid UTF-8 in any measured field is rejected as a typed diagnostic,
	// never silently counted or replaced. RC mutation (family: definition
	// wire): dropping the UTF-8 gate — first assertion: the invalid_utf8
	// diagnostic must fire.
	t.Run("definition-bytes-invalid-utf8", func(t *testing.T) {
		bad := "\xff\xfe"
		_, err := Bind([]Item{{Name: "a", If: &bad}}, 0)
		wantDiag(t, err, "invalid_utf8", "items", -1)
	})
}

// edgeCount recomputes the distinct dependency edges a fixture generates
// (needs pairs plus sequential order edges, deduplicated) exactly the way
// Bind does, so fixtures are checked against the production counting rule.
func edgeCount(items []Item) int {
	seen := map[[2]int]bool{}
	for i := range items {
		for _, n := range items[i].Needs {
			for j := range items {
				if items[j].Name == n {
					seen[[2]int{j, i}] = true
					break
				}
			}
		}
		if items[i].Sequential && i+1 < len(items) {
			seen[[2]int{i, i + 1}] = true
		}
	}
	return len(seen)
}

// exactEdges builds a DAG with exactly n distinct needs edges, derived from
// the production limits: MaxNeeds producers (== MaxNeeds fan-in per
// consumer) and ceil(n/MaxNeeds) consumers, each needing the first
// min(MaxNeeds, remainder) producers. All pair counts are distinct, so
// distinct edges = distinct needs entries.
func exactEdges(n int) []Item {
	fan := MaxNeeds // production limit, never a hardcoded copy
	items := make([]Item, fan)
	for i := range items {
		items[i] = Item{Name: fmt.Sprintf("p%d", i)}
	}
	for k := 0; k*fan < n; k++ {
		m := n - k*fan
		if m > fan {
			m = fan
		}
		needs := make([]string, m)
		for j := 0; j < m; j++ {
			needs[j] = fmt.Sprintf("p%d", j)
		}
		items = append(items, Item{Name: fmt.Sprintf("c%d", k), Needs: needs})
	}
	return items
}

// overEdges builds a DAG with n+1 distinct edges so the MaxEdges limit fires.
func overEdges(n int) []Item {
	items := exactEdges(n)
	return append(items, Item{Name: "over", Needs: []string{"p0"}})
}

// refDefinitionJSON emits the exact reference encoding of the versioned
// wire shape via a compact encoding/json Encoder with HTML escaping
// disabled — the oracle definitionDocBytes is held to. Field order in the
// structs matches the fixed wire order (id, needs, if, seq); omitempty
// models the absent-field rules.
func refDefinitionJSON(t *testing.T, items []Item) []byte {
	t.Helper()
	type wireItem struct {
		ID    string   `json:"id"`
		Needs []string `json:"needs,omitempty"`
		If    *string  `json:"if,omitempty"`
		Seq   bool     `json:"seq,omitempty"`
	}
	type wireDoc struct {
		V     int        `json:"v"`
		Items []wireItem `json:"items"`
	}
	doc := wireDoc{V: definitionWireVersion}
	for _, it := range items {
		doc.Items = append(doc.Items, wireItem{ID: it.Name, Needs: it.Needs, If: it.If, Seq: it.Sequential})
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		t.Fatalf("reference encoder failed: %v", err)
	}
	return bytes.TrimRight(buf.Bytes(), "\n")
}

// Fails if answers.<id> may read a sibling that does not export, or be compared
// with anything but a string literal.
func TestAnswerReferenceStaticRules(t *testing.T) {
	gate := s("answers.review == 'yes'")
	items := []Item{{Name: "review"}, {Name: "publish", Needs: []string{"review"}, If: gate}}
	_, err := Bind(items, 0)
	wantDiag(t, err, "answer_not_exported", "items[1].if", -1)
	items[0].ExportsAnswer = true
	graph, err := Bind(items, 0)
	if err != nil {
		t.Fatal(err)
	}
	if refs := graph.Programs[1].AnswerRefs(); len(refs) != 1 || refs[0] != "review" {
		t.Fatal(refs)
	}
	for source, code := range map[string]string{
		"answers.review":                        "type_boolean_required",
		"answers.review == answers.review":      "type_answer_literal",
		"answers.review == null":                "type_answer_literal",
		"answers.review == 1":                   "type_answer_literal",
		"answers.review == needs.review.result": "type_answer_literal",
		"answers.review.text == 'yes'":          "not_yet_available",
		"answers.other == 'yes'":                "unknown_need",
	} {
		_, err := Compile(source, "if", []string{"review"})
		wantDiag(t, err, code, "if", -1)
	}
}
