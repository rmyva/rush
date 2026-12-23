package routed

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Why a sessionbatch.BatchStore method may stay on the shared store.
var sharedBatchMethods = map[string]string{
	// The hook calls these on the store of the root's database.
	"Reserve": "commit hook", "ReserveIdentity": "commit hook", "Project": "commit hook",
	// Rootless or multi-owner maintenance of the shared store (step R3-5).
	"BatchRecoverDeadHost": "R3-5", "BatchRecoverPass": "R3-5", "RecoverHostsOnce": "R3-5",
	"BatchCountExpired": "R3-5", "BatchPurgeExpired": "R3-5", "BatchPurgeExpiredWithin": "R3-5",
	// A tree root is not listed here: batch_stop then finds it through the
	// caller's ancestry, which reaches no descendant's root. Delegation is refused.
	"LiveRootsForHost": "part D", "BatchBindChildSession": "part D",
	// Questions are refused.
	"BatchPublishQuestion": "E1", "BatchPublishQuestionExact": "E1", "BatchNextQuestionSequence": "E1",
	"BatchConsumeChildAnswer": "E1", "BatchResolveChildQuestions": "E1", "BatchAcceptChildAnswerExact": "E1",
	// rush batch and API batches keep their owner in the shared store.
	"BatchCLIIdentities": "E2", "BatchCLIFind": "E2", "BatchCLIGetNode": "E2", "BatchCLIPollControl": "E2",
	"BatchSettleCLIWakeDebt": "E2", "BatchRemoveFinishedRoot": "E2", "DeleteRoot": "E2",
	"BatchAPIRoots": "E2", "BatchAPIHeldQuestions": "E2", "BatchOwnsRows": "E2",
	// Deletion, reset, rerun and history views are refused or not routed.
	"BatchOwnerDeleteHistory": "R3-6", "BatchHistoryReconcileDelivery": "R3-6",
	"BatchDisposeLegacyBoundNotices": "R3-6", "BatchResetOwnerHistory": "R3-6", "BatchRerunReconcile": "R3-6",
	"BatchHistorySnapshot": "R3-7", "BatchHistoryRootViews": "R3-7",
	"BatchCountJobsOlderThan": "R3-8", "BatchPurgeJobsOlderThan": "R3-8",
}

func batchStoreMethods(t *testing.T, pattern string) []string {
	t.Helper()
	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	var out []string
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || !fn.Name.IsExported() {
				continue
			}
			if star, ok := fn.Recv.List[0].Type.(*ast.StarExpr); ok {
				if ident, ok := star.X.(*ast.Ident); ok && ident.Name == "BatchStore" {
					out = append(out, fn.Name.Name)
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

// Fails if a BatchStore method is added without a routing decision.
func TestEveryBatchStoreMethodHasARoute(t *testing.T) {
	inner := batchStoreMethods(t, filepath.Join("..", "..", "batch", "sessionbatch", "*.go"))
	routedHere := batchStoreMethods(t, "batch*.go")
	require.NotEmpty(t, inner)
	for _, name := range inner {
		_, shared := sharedBatchMethods[name]
		require.NotEqual(t, shared, slices.Contains(routedHere, name), "%s must be routed or listed as shared", name)
	}
	for name := range sharedBatchMethods {
		require.Contains(t, inner, name)
	}
}
