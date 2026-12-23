package routed_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/stretchr/testify/require"
)

// enqueueContinuation queues a finalization call of owner through svc.
func enqueueContinuation(t *testing.T, svc coresession.Service, owner string) coresession.SessionAgentCallData {
	t.Helper()
	ctx := context.Background()
	bound, err := svc.(coresession.AgentFinalizationService).BindAgentFinalization(ctx,
		coresession.AgentFinalizationIdentity{SessionID: owner, LogicalCallID: "call", Generation: 1})
	require.NoError(t, err)
	trusted, err := coresession.WithAgentFinalizationContext(ctx, bound)
	require.NoError(t, err)
	data := coresession.SessionAgentCallData{
		SessionID: owner, LogicalCallID: "call", Prompt: "compose", AutoResumed: true,
		FinalizationRequirement: coresession.CaptureAgentFinalizationContext(trusted).Requirement(),
	}
	raw, err := json.Marshal(data)
	require.NoError(t, err)
	require.NoError(t, svc.EnqueueRunQueueEntry(trusted, "row", owner, raw))
	return data
}

// restoreAndRecord consumes the continuation and then records a failure, both
// through the leased entry. Only a consumed continuation takes this code.
func restoreAndRecord(t *testing.T, svc coresession.Service, entry *coresession.RunQueueEntry, data coresession.SessionAgentCallData, writer func() (*sql.DB, func())) {
	t.Helper()
	ctx := context.Background()
	_, err := svc.(coresession.AgentFinalizationQueueService).RestoreAgentFinalizationQueue(
		coresession.WithFinalizationQueueLease(ctx, entry), "row", data)
	require.NoError(t, err)
	require.NoError(t, coresession.RecordFinalizationQueueFailure(ctx, entry, errors.New("boom")))
	conn, release := writer()
	defer release()
	var code string
	require.NoError(t, conn.QueryRowContext(ctx,
		`SELECT failure_code FROM session_agent_finalization_continuations WHERE row_id='row'`).Scan(&code))
	require.Equal(t, "continuation_execution_failed", code)
}

// A one-handle pool closes the database the row was leased on. Fails if
// Lease.InTree keeps the bound writer (the restore reports a changed
// continuation), or if RecordQueueFailure drops its tree lease.
func TestTreeQueueLeaseSurvivesEviction(t *testing.T) {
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
	writer := func() (*sql.DB, func()) {
		conn, release, err := lease(ctx)
		require.NoError(t, err)
		return conn, release
	}

	first, release := writer()
	svc := coresession.NewService(db.New(first), first)
	_, err = svc.CreateWithID(ctx, "owner", "title")
	require.NoError(t, err)
	data := enqueueContinuation(t, svc, "owner")
	entry, err := svc.LeaseRunQueueEntry(ctx, "owner", "pump", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, entry.FinalizationLease)
	entry.FinalizationLease = entry.FinalizationLease.InTree(lease)
	release()

	_, err = tree.Open(ctx, "other")
	require.NoError(t, err)
	require.NoError(t, tree.Release("other"))
	require.Error(t, first.PingContext(ctx), "the leased database must be closed")

	second, release := writer()
	defer release()
	restoreAndRecord(t, coresession.NewService(db.New(second), second), entry, data,
		func() (*sql.DB, func()) { return second, func() {} })
}

// Fails if the routed LeaseRunQueueEntry drops InTree.
func TestRoutedQueueLeaseSurvivesEviction(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	tree := f.sessions.(*routed.Service).Trees()
	data := enqueueContinuation(t, f.sessions, "resident")
	entry, err := f.sessions.LeaseRunQueueEntry(ctx, "resident", "pump", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, entry.FinalizationLease)

	conns, err := tree.Open(ctx, "resident")
	require.NoError(t, err)
	require.NoError(t, tree.Release("resident"))
	for i := range treestore.DefaultMaxOpen {
		id := fmt.Sprintf("other-%d", i)
		require.NoError(t, tree.Create(ctx, id))
		_, err := tree.Open(ctx, id)
		require.NoError(t, err)
		require.NoError(t, tree.Release(id))
	}
	require.Error(t, conns.Write.PingContext(ctx), "the leased database must be closed")

	restoreAndRecord(t, f.sessions, entry, data, func() (*sql.DB, func()) {
		conns, err := tree.Open(ctx, "resident")
		require.NoError(t, err)
		return conns.Write, func() { require.NoError(t, tree.Release("resident")) }
	})
}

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
