package routed

import (
	"context"
	"database/sql"
	"maps"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// BatchStore is sessionbatch.BatchStore reading and writing the batch rows of a
// tree session in its tree database. A method not declared here stays on the
// shared store; batch_test.go says why for each.
type BatchStore struct {
	*sessionbatch.BatchStore
	tree   *treestore.Store
	shared treestore.Conns
}

// NewBatchStore is a store over the shared handles; reader may be nil.
func NewBatchStore(writer, reader *sql.DB) *BatchStore {
	shared := treestore.Conns{Write: writer, Read: reader}
	if reader == nil {
		shared.Read = writer
	}
	return &BatchStore{BatchStore: sessionbatch.NewBatchStoreWithReader(writer, reader), shared: shared}
}

// Routed returns s routing through the tree store of sessions, a Service.
func (s *BatchStore) Routed(sessions any) *BatchStore {
	tree := treesOf(sessions)
	if tree == nil || s == nil {
		return s
	}
	c := *s
	c.tree = tree
	return &c
}

// Unrouted is the shared store of s; nil for a nil s, which callers without a
// store pass.
func (s *BatchStore) Unrouted() *sessionbatch.BatchStore {
	if s == nil {
		return nil
	}
	return s.BatchStore
}

func treesOf(sessions any) *treestore.Store {
	if t, ok := sessions.(interface{ Trees() *treestore.Store }); ok {
		return t.Trees()
	}
	return nil
}

// Trees is a tree store as Routed takes it, for a process without a Service.
type Trees struct{ Store *treestore.Store }

// Trees returns the store.
func (t Trees) Trees() *treestore.Store { return t.Store }

// TreeWriter returns the tree writer holding sessionID, or nil for shared.
func (s *BatchStore) TreeWriter(ctx context.Context, sessionID string) (*sql.DB, func(), error) {
	conns, release, err := s.tree.Route(ctx, sessionID, s.shared)
	if err != nil {
		return nil, nil, err
	}
	if conns.Write == s.shared.Write {
		return nil, release, nil
	}
	return conns.Write, release, nil
}

// OwnerWriter is shared, or the writer of the tree holding sessionID. s may be
// nil. Call release once done.
func (s *BatchStore) OwnerWriter(ctx context.Context, sessionID string, shared *sql.DB) (*sql.DB, func(), error) {
	if s == nil {
		return shared, func() {}, nil
	}
	writer, release, err := s.TreeWriter(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}
	if writer == nil {
		writer = shared
	}
	return writer, release, nil
}

// RootWriter is OwnerWriter for a caller that knows only the root.
func (s *BatchStore) RootWriter(ctx context.Context, rootID string, shared *sql.DB) (*sql.DB, func(), error) {
	if s == nil {
		return shared, func() {}, nil
	}
	treeID, err := s.tree.RootTree(ctx, rootID)
	if err != nil {
		return nil, nil, err
	}
	if treeID == "" {
		return shared, func() {}, nil
	}
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return nil, nil, err
	}
	return conns.Write, release, nil
}

func (s *BatchStore) at(conns treestore.Conns) *sessionbatch.BatchStore {
	if conns.Write == s.shared.Write {
		return s.BatchStore
	}
	return sessionbatch.NewBatchStoreWithReader(conns.Write, conns.Read)
}

// bind makes messages usable in a transaction of the database of conns.
func (s *BatchStore) bind(conns treestore.Conns, messages message.Service) message.Service {
	if conns.Write == s.shared.Write {
		return messages
	}
	return message.OnHandles(messages, conns.Write, conns.Read)
}

// onOwner runs f on the store of sessionID under at most one tree lease.
func onOwner[T any](ctx context.Context, s *BatchStore, sessionID string, f func(*sessionbatch.BatchStore, treestore.Conns) (T, error)) (T, error) {
	conns, release, err := s.tree.Route(ctx, sessionID, s.shared)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return f(s.at(conns), conns)
}

// onRoot is onOwner for a method that knows only the root.
func onRoot[T any](ctx context.Context, s *BatchStore, rootID string, f func(*sessionbatch.BatchStore) (T, error)) (T, error) {
	var zero T
	treeID, err := s.tree.RootTree(ctx, rootID)
	if err != nil {
		return zero, err
	}
	if treeID == "" {
		return f(s.BatchStore)
	}
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return zero, err
	}
	defer release()
	return f(s.at(conns))
}

// split runs f on shared for the shared ids and once for each tree session.
func (s *BatchStore) split(ctx context.Context, ids []string, f func(*sessionbatch.BatchStore, []string) error) error {
	if !s.tree.Reserving() {
		return f(s.BatchStore, ids)
	}
	var shared []string
	for _, id := range ids {
		treeID, err := s.tree.ResidentTree(ctx, id)
		if err != nil {
			return err
		}
		if treeID == "" {
			shared = append(shared, id)
			continue
		}
		if _, err := onOwner(ctx, s, id, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
			return struct{}{}, f(t, []string{id})
		}); err != nil {
			return err
		}
	}
	if len(shared) == 0 {
		return nil
	}
	return f(s.BatchStore, shared)
}

func (s *BatchStore) BatchProbeLive(ctx context.Context, p sessionbatch.BatchLiveProbe) (string, bool, error) {
	conns, release, err := s.tree.Route(ctx, p.Owner, s.shared)
	if err != nil {
		return "", false, err
	}
	defer release()
	return s.at(conns).BatchProbeLive(ctx, p)
}

func (s *BatchStore) Read(ctx context.Context, owner, root string) (sessionbatch.BatchSnapshot, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (sessionbatch.BatchSnapshot, error) {
		return t.Read(ctx, owner, root)
	})
}

func (s *BatchStore) RootOwner(ctx context.Context, root string) (string, error) {
	return onRoot(ctx, s, root, func(t *sessionbatch.BatchStore) (string, error) { return t.RootOwner(ctx, root) })
}

// LiveRootsForHost reads shared and every readable tree.
func (s *BatchStore) LiveRootsForHost(ctx context.Context, host string) ([]db.BatchNode, error) {
	out, err := s.BatchStore.LiveRootsForHost(ctx, host)
	if err != nil {
		return nil, err
	}
	err = s.tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		part, err := s.at(conns).LiveRootsForHost(ctx, host)
		out = append(out, part...)
		return err
	})
	if err != nil && !treestore.IsUnreadable(err) {
		return nil, err
	}
	return out, nil
}

func (s *BatchStore) BatchBindChildSession(ctx context.Context, owner, host, runner, root, node string, token uint64, child string) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchBindChildSession(ctx, owner, host, runner, root, node, token, child)
	})
	return err
}

func (s *BatchStore) BatchExportedAnswer(ctx context.Context, node jobbatch.ID) (string, bool, error) {
	root, _, _ := strings.Cut(string(node), ".")
	treeID, err := s.tree.RootTree(ctx, root)
	if err != nil {
		return "", false, err
	}
	if treeID == "" {
		return s.BatchStore.BatchExportedAnswer(ctx, node)
	}
	conns, release, err := s.tree.Lease(ctx, treeID)
	if err != nil {
		return "", false, err
	}
	defer release()
	return s.at(conns).BatchExportedAnswer(ctx, node)
}

func (s *BatchStore) BatchRecoverRoot(ctx context.Context, rootID string, probe sessionbatch.BatchHostProbe) (sessionbatch.BatchRecoveryOutcome, error) {
	return onRoot(ctx, s, rootID, func(t *sessionbatch.BatchStore) (sessionbatch.BatchRecoveryOutcome, error) {
		return t.BatchRecoverRoot(ctx, rootID, probe)
	})
}

func (s *BatchStore) BatchSettleDeadHostRoot(ctx context.Context, owner, root string, probe sessionbatch.BatchHostProbe, wake bool) (sessionbatch.BatchRecoveryOutcome, error) {
	settle := func(t *sessionbatch.BatchStore) (sessionbatch.BatchRecoveryOutcome, error) {
		return t.BatchSettleDeadHostRoot(ctx, owner, root, probe, wake)
	}
	if owner == "" {
		return onRoot(ctx, s, root, settle)
	}
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (sessionbatch.BatchRecoveryOutcome, error) {
		return settle(t)
	})
}

// BatchSweepDeadHosts with an empty owner sweeps the shared store only.
func (s *BatchStore) BatchSweepDeadHosts(ctx context.Context, owner string, probe sessionbatch.BatchHostProbe) (map[string]sessionbatch.BatchRecoveryOutcome, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (map[string]sessionbatch.BatchRecoveryOutcome, error) {
		return t.BatchSweepDeadHosts(ctx, owner, probe)
	})
}

func (s *BatchStore) BatchRecoverOwnerScope(ctx context.Context, owner string, probe sessionbatch.BatchHostProbe) (map[string]sessionbatch.BatchRecoveryOutcome, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (map[string]sessionbatch.BatchRecoveryOutcome, error) {
		return t.BatchRecoverOwnerScope(ctx, owner, probe)
	})
}

func (s *BatchStore) PendingControls(ctx context.Context, owner, host, root string) ([]db.BatchControlRequest, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) ([]db.BatchControlRequest, error) {
		return t.PendingControls(ctx, owner, host, root)
	})
}

func (s *BatchStore) BatchDeliveryRootEnvelope(ctx context.Context, owner, root string) (coresession.BatchDeliveryEnvelope, bool, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		return coresession.BatchDeliveryEnvelope{}, false, err
	}
	defer release()
	return s.at(conns).BatchDeliveryRootEnvelope(ctx, owner, root)
}

func (s *BatchStore) BatchDeliveryOneItemCompletion(ctx context.Context, owner, root string) (coresession.BatchDeliveryEnvelope, bool, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		return coresession.BatchDeliveryEnvelope{}, false, err
	}
	defer release()
	return s.at(conns).BatchDeliveryOneItemCompletion(ctx, owner, root)
}

func (s *BatchStore) BatchDeliveryElectInline(ctx context.Context, messages message.Service, owner, root string, params message.CreateMessageParams) (sessionbatch.BatchInlineAnnouncement, bool, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		return sessionbatch.BatchInlineAnnouncement{}, false, err
	}
	defer release()
	return s.at(conns).BatchDeliveryElectInline(ctx, s.bind(conns, messages), owner, root, params)
}

func (s *BatchStore) BatchDeliveryElectStarted(ctx context.Context, messages message.Service, owner, root string, params message.CreateMessageParams) (message.Message, bool, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		return message.Message{}, false, err
	}
	defer release()
	return s.at(conns).BatchDeliveryElectStarted(ctx, s.bind(conns, messages), owner, root, params)
}

func (s *BatchStore) BatchAnnounceStarted(ctx context.Context, messages message.Service, owner, root string, params message.CreateMessageParams) (message.Message, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, c treestore.Conns) (message.Message, error) {
		return t.BatchAnnounceStarted(ctx, s.bind(c, messages), owner, root, params)
	})
}

func (s *BatchStore) BatchAnnounceInlineResult(ctx context.Context, messages message.Service, owner, root string, params message.CreateMessageParams) (sessionbatch.BatchInlineAnnouncement, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, c treestore.Conns) (sessionbatch.BatchInlineAnnouncement, error) {
		return t.BatchAnnounceInlineResult(ctx, s.bind(c, messages), owner, root, params)
	})
}

func (s *BatchStore) BatchConsumeToolResult(ctx context.Context, messages message.Service, owner string, identity sessionbatch.BatchToolResultIdentity, params message.CreateMessageParams) (message.Message, bool, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		return message.Message{}, false, err
	}
	defer release()
	return s.at(conns).BatchConsumeToolResult(ctx, s.bind(conns, messages), owner, identity, params)
}

func (s *BatchStore) BatchPullNotices(ctx context.Context, messages message.Service, owner string, build func(sessionbatch.BatchNoticeRow) message.CreateMessageParams) ([]sessionbatch.BatchPulledNotice, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, c treestore.Conns) ([]sessionbatch.BatchPulledNotice, error) {
		return t.BatchPullNotices(ctx, s.bind(c, messages), owner, build)
	})
}

func (s *BatchStore) BatchReactionCaptureDebtSnapshot(ctx context.Context, owner string) (sessionbatch.BatchDebtSnapshot, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (sessionbatch.BatchDebtSnapshot, error) {
		return t.BatchReactionCaptureDebtSnapshot(ctx, owner)
	})
}

func (s *BatchStore) BatchReactionDebtExists(ctx context.Context, owner string) (bool, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (bool, error) {
		return t.BatchReactionDebtExists(ctx, owner)
	})
}

func (s *BatchStore) BatchReactionVisibleDebtExists(ctx context.Context, owner string) (bool, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (bool, error) {
		return t.BatchReactionVisibleDebtExists(ctx, owner)
	})
}

func (s *BatchStore) BatchReactionPendingInclusiveDebtRows(ctx context.Context, owner string) (sessionbatch.BatchPendingDebt, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (sessionbatch.BatchPendingDebt, error) {
		return t.BatchReactionPendingInclusiveDebtRows(ctx, owner)
	})
}

func (s *BatchStore) BatchReactionPendingInclusiveDebtSummary(ctx context.Context, owner string) (bool, []string, error) {
	conns, release, err := s.tree.Route(ctx, owner, s.shared)
	if err != nil {
		// Unknown debt is never "no debt".
		return true, nil, err
	}
	defer release()
	return s.at(conns).BatchReactionPendingInclusiveDebtSummary(ctx, owner)
}

func (s *BatchStore) BatchReactionMarkReactedWithMessageUpdate(ctx context.Context, messages message.Service, owner string, msg message.Message) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, c treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchReactionMarkReactedWithMessageUpdate(ctx, s.bind(c, messages), owner, msg)
	})
	return err
}

func (s *BatchStore) BatchReactionIncrementWakeAttempts(ctx context.Context, owner string, snap sessionbatch.BatchDebtSnapshot) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchReactionIncrementWakeAttempts(ctx, owner, snap)
	})
	return err
}

func (s *BatchStore) BatchReactionSettleReactedFailed(ctx context.Context, owner string, snap sessionbatch.BatchDebtSnapshot) error {
	_, err := onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchReactionSettleReactedFailed(ctx, owner, snap)
	})
	return err
}

func (s *BatchStore) BatchReactionSettleReactedFailedWithMarker(ctx context.Context, owner string, snap sessionbatch.BatchDebtSnapshot, text string) (int64, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (int64, error) {
		return t.BatchReactionSettleReactedFailedWithMarker(ctx, owner, snap, text)
	})
}

func (s *BatchStore) BatchReactionMaxWakeAttempts(ctx context.Context, owner string, snap sessionbatch.BatchDebtSnapshot) (int, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (int, error) {
		return t.BatchReactionMaxWakeAttempts(ctx, owner, snap)
	})
}

func (s *BatchStore) BatchReactionListReactedFailedText(ctx context.Context, owner string) ([]sessionbatch.BatchReactedFailedText, error) {
	return onOwner(ctx, s, owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) ([]sessionbatch.BatchReactedFailedText, error) {
		return t.BatchReactionListReactedFailedText(ctx, owner)
	})
}

func (s *BatchStore) BatchReactionDebtOwners(ctx context.Context, owners []string) (map[string]bool, error) {
	out := make(map[string]bool, len(owners))
	err := s.split(ctx, owners, func(t *sessionbatch.BatchStore, ids []string) error {
		part, err := t.BatchReactionDebtOwners(ctx, ids)
		maps.Copy(out, part)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *BatchStore) BatchReactionSetWakeZeroForOwners(ctx context.Context, owners []string) error {
	return s.split(ctx, owners, func(t *sessionbatch.BatchStore, ids []string) error {
		return t.BatchReactionSetWakeZeroForOwners(ctx, ids)
	})
}

func (s *BatchStore) BatchStopOwners(ctx context.Context, owners []string) ([]sessionbatch.BatchStopOwnerTarget, error) {
	var out []sessionbatch.BatchStopOwnerTarget
	err := s.split(ctx, owners, func(t *sessionbatch.BatchStore, ids []string) error {
		part, err := t.BatchStopOwners(ctx, ids)
		out = append(out, part...)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *BatchStore) BatchAnswerOwnerStop(ctx context.Context, target sessionbatch.BatchStopOwnerTarget) error {
	_, err := onOwner(ctx, s, target.Owner, func(t *sessionbatch.BatchStore, _ treestore.Conns) (struct{}, error) {
		return struct{}{}, t.BatchAnswerOwnerStop(ctx, target)
	})
	return err
}
