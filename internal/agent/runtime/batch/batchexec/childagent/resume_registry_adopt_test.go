package childagent

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func adoptedLeaves() []AdoptedLeaf {
	return []AdoptedLeaf{{
		Owner: "owner", Root: "r1", Node: "r1.a", QuestionToken: 2, Seq: 1,
		ChildSessionID: "child", RouteRevision: 7, ToolCallID: "call-1", Depth: 1,
	}}
}

// TestAdoptedRegistryMissIsNotFreshStart pins the adopted-root seal: an
// imported resting root resolves its stored leaves, a MISS on an adopted root
// is ResumeStale (never a fresh Start), a miss on a non-adopted root stays
// ResumeNone, and repeated adoption is idempotent.
//
// Revert-check: make a registry miss always return ResumeNone — the adopted
// missing-node assertion fails.
func TestAdoptedRegistryMissIsNotFreshStart(t *testing.T) {
	r := NewResumeRegistry()
	require.NoError(t, r.AdoptRoot("r1", adoptedLeaves()))
	require.Equal(t, 1, r.Len())

	entry, verdict := r.Resolve(ResumeRef{Owner: "owner", Root: "r1", Node: "r1.a"}, 5)
	require.Equal(t, ResumeUse, verdict)
	require.NotNil(t, entry)
	require.Equal(t, "owner", entry.Owner)
	require.Equal(t, "r1", entry.Root)
	require.Equal(t, "r1.a", entry.Node)
	require.EqualValues(t, 2, entry.QuestionToken)
	require.EqualValues(t, 1, entry.Seq)
	require.Equal(t, "child", entry.ChildSessionID)
	require.EqualValues(t, 7, entry.RouteRevision)
	require.Equal(t, "call-1", entry.ToolCallID)
	depth, heldDepth := entry.Scope.HeldDepth()
	require.True(t, heldDepth)
	require.Equal(t, 1, depth)
	seq, heldSeq := entry.Scope.HeldParkSequence()
	require.True(t, heldSeq)
	require.EqualValues(t, 1, seq)

	_, verdict = r.Resolve(ResumeRef{Owner: "owner", Root: "r1", Node: "r1.missing"}, 5)
	require.Equal(t, ResumeStale, verdict, "an adopted root's miss must fail closed")

	_, verdict = r.Resolve(ResumeRef{Owner: "owner", Root: "r2", Node: "r2.missing"}, 5)
	require.Equal(t, ResumeNone, verdict, "a non-adopted root's miss stays ResumeNone")

	require.NoError(t, r.AdoptRoot("r1", adoptedLeaves()), "identical re-adoption is a no-op")
	require.Equal(t, 1, r.Len())

	conflict := adoptedLeaves()
	conflict[0].ChildSessionID = "other"
	require.Error(t, r.AdoptRoot("r1", conflict), "a changed field is a conflict")
	require.Equal(t, 1, r.Len())

	psnap, pverdict := r.Probe("owner", "r1", "r1.a", 2, 1, "child", 7, 1)
	require.Equal(t, ProbeReady, pverdict)
	require.NotNil(t, psnap)
}

// A never-started node of an adopted root may start fresh, until it parks.
func TestAdoptedRootLetsFreshNodesStart(t *testing.T) {
	r := NewResumeRegistry()
	require.NoError(t, r.AdoptRoot("r1", adoptedLeaves(), "r1.b"))
	ref := ResumeRef{Owner: "owner", Root: "r1", Node: "r1.b"}
	_, verdict := r.Resolve(ref, 5)
	require.Equal(t, ResumeNone, verdict)

	r.Register(ResumeEntry{Owner: "owner", Root: "r1", Node: "r1.b", ChildSessionID: "c", Scope: NewScope()})
	_, verdict = r.Resolve(ref, 6)
	require.Equal(t, ResumeUse, verdict)
	delete(r.entries, keyOf("r1", "r1.b")) // consumed and removed
	_, verdict = r.Resolve(ref, 7)
	require.Equal(t, ResumeStale, verdict, "a node that parked is sealed again")

	require.Error(t, r.AdoptRoot("r1", adoptedLeaves(), "r1.a"), "a parked leaf is not fresh")
}
