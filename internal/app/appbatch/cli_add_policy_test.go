package appbatch

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
)

func TestRejectAddedRootPolicy(t *testing.T) {
	t.Parallel()
	plain := jobbatch.Spec{Batch: &jobbatch.BatchSpec{}}
	resumable := jobbatch.Spec{Batch: &jobbatch.BatchSpec{Resumable: true}}

	require.NoError(t, rejectAddedRootPolicy(nil))
	require.NoError(t, rejectAddedRootPolicy([]jobbatch.Spec{{}, plain}))

	err := rejectAddedRootPolicy([]jobbatch.Spec{plain, resumable})
	var diag *logic.Diagnostic
	require.ErrorAs(t, err, &diag)
	require.Equal(t, "invalid_placement", diag.Code)
	require.Equal(t, "items[1]", diag.Path)
	require.Equal(t, "mode", diag.Feature)
}

// TestBatchAddRouteGateOrdering pins the add-core restructure from the
// free-function boundary: BatchAdd and BatchAddWithQuestionRoute keep their
// pre-existing refusal order (owner runtime first, then batch store), so the
// LOCAL-Q route inheritance is dormant for every caller without a real
// installed runtime.
func TestBatchAddRouteGateOrdering(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	items := []jobbatch.Spec{{Batch: &jobbatch.BatchSpec{}}}
	// Zero params: the owner-runtime gate fires for both entries, before any
	// route decision is consulted.
	errAdd := BatchAdd(BatchCLIParams{}, ctx, "root", "root", items)
	require.ErrorContains(t, errAdd, "owner-process-only")
	errExplicit := BatchAddWithQuestionRoute(BatchCLIParams{}, ctx, "root", "root", items, true)
	require.ErrorContains(t, errExplicit, "owner-process-only")
	// Owner runtime without a store: the batch-store gate fires for both
	// entries; no route refusal can precede store availability.
	p := c3bDurableParams(t, t.TempDir())
	require.ErrorContains(t, BatchAdd(p, ctx, "root", "root", items), "batch store unavailable")
	require.ErrorContains(t, BatchAddWithQuestionRoute(p, ctx, "root", "root", items, true), "batch store unavailable")
}
