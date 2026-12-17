package appbatch

import (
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
