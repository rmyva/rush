package routed_test

import (
	"context"
	"database/sql"
	"testing"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// A one-handle pool closes the bound database. Fails if InTree keeps the bound
// writer or inner capability instead of leasing per operation.
func TestTreeFinalizationAuthoritySurvivesEviction(t *testing.T) {
	ctx := context.Background()
	tree, err := treestore.New(ctx, t.TempDir(), 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tree.Close()) })
	require.NoError(t, tree.Create(ctx, "owner"))
	require.NoError(t, tree.Create(ctx, "other"))
	lease := func(ctx context.Context) (*sql.DB, func(), error) {
		conns, err := tree.Open(ctx, "owner")
		if err != nil {
			return nil, nil, err
		}
		return conns.Write, func() { require.NoError(t, tree.Release("owner")) }, nil
	}

	first, release, err := lease(ctx)
	require.NoError(t, err)
	svc := coresession.NewService(db.New(first), first)
	_, err = svc.CreateWithID(ctx, "owner", "title")
	require.NoError(t, err)
	bound, err := svc.(coresession.AgentFinalizationService).BindAgentFinalization(ctx,
		coresession.AgentFinalizationIdentity{SessionID: "owner", LogicalCallID: "call", Generation: 1})
	require.NoError(t, err)
	authority := bound.InTree(lease)
	release()

	_, err = tree.Open(ctx, "other")
	require.NoError(t, err)
	require.NoError(t, tree.Release("other"))
	require.Error(t, first.PingContext(ctx), "the bound database must be closed")

	require.NoError(t, authority.Revalidate(ctx))
	scoped, err := coresession.WithAgentFinalizationContext(ctx, authority)
	require.NoError(t, err)
	second, release, err := lease(ctx)
	require.NoError(t, err)
	defer release()
	done, admission, err := coresession.AdmitFinalizationMutation(scoped, second, "owner")
	require.NoError(t, err)
	require.True(t, admission.HasOwner("owner"))
	require.NoError(t, done())
}
