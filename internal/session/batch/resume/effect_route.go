package resume

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"

	"github.com/PHPCraftdream/rush/internal/store/db"
)

type EffectDecisionDisposition struct {
	DecisionID       string
	ExpectedRevision int64
	RouteRevision    int64
	Actor            RoutePrincipal
	Kind             string
	ResultReference  string
	Time             int64
}

func (r EffectRecorder) AssignDecisionRoute(ctx context.Context, decisionID string, rev int64, assignee RoutePrincipal, endpoint string, deadline, at int64) (int64, error) {
	if decisionID == "" || rev != 0 || at <= 0 || deadline <= at || !endpointOK(endpoint) {
		return 0, fmt.Errorf("resume: invalid effect route: %w", ErrValidation)
	}
	if err := validateRoutePrincipal(assignee); err != nil {
		return 0, err
	}
	if assignee.Kind != "session" {
		return 0, ErrRouteUnauthorized
	}
	var assigned int64
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		decision, err := q.GetBatchEffectDecisionByID(ctx, decisionID)
		if err != nil {
			return err
		}
		if decision.RouteRevision != 0 || decision.DecisionKind != EffectDecisionKind {
			return ErrEffectMismatch
		}
		op, err := q.GetBatchEffectOperation(ctx, db.GetBatchEffectOperationParams{
			RootID: decision.RootID, NodeID: decision.NodeID, LogicalToken: decision.LogicalToken,
			StepOrdinal: decision.StepOrdinal, OperationOrdinal: decision.OperationOrdinal,
		})
		if err != nil {
			return err
		}
		hops, err := sessionRouteHops(ctx, q, op.OwnerSessionID, assignee.ID, endpoint)
		if err != nil {
			return err
		}
		encoded, err := json.Marshal(hops)
		if err != nil {
			return err
		}
		rows, err := q.UpdateBatchEffectDecisionRoute(ctx, db.UpdateBatchEffectDecisionRouteParams{
			RouteRevision: 1, AssigneeKind: assignee.Kind, AssigneeID: assignee.ID,
			EndpointKind: endpoint, ReachedHopsJson: string(encoded),
			Deadline: sql.NullInt64{Int64: deadline, Valid: true}, TimeFloor: at,
			DecisionID: decisionID, ExpectedRevision: 0,
		})
		if err != nil {
			return err
		}
		if rows != 1 {
			return ErrRouteStale
		}
		assigned = 1
		return nil
	})
	return assigned, err
}

func (r EffectRecorder) ForwardDecision(ctx context.Context, d EffectDecisionDisposition) error {
	if d.DecisionID == "" || d.ExpectedRevision <= 0 || d.RouteRevision <= d.ExpectedRevision || d.Time <= 0 {
		return ErrValidation
	}
	if err := validateRoutePrincipal(d.Actor); err != nil {
		return err
	}
	if d.Kind != "defer" && d.Kind != "stop" && d.Kind != "result_reference" {
		return ErrValidation
	}
	if d.Kind == "result_reference" {
		if err := validText("result_reference", d.ResultReference, MaxIDBytes); err != nil {
			return err
		}
	} else if d.ResultReference != "" {
		return ErrValidation
	}
	return effectTx(ctx, r.Conn, func(q *db.Queries) error {
		decision, err := q.GetBatchEffectDecisionByID(ctx, d.DecisionID)
		if err != nil {
			return err
		}
		if decision.AssigneeKind != d.Actor.Kind || decision.AssigneeID != d.Actor.ID {
			return ErrRouteUnauthorized
		}
		if decision.RouteRevision != d.ExpectedRevision {
			return ErrRouteStale
		}
		if decision.Disposition != "" {
			return ErrConflict
		}
		if d.RouteRevision != d.ExpectedRevision+1 {
			return ErrRouteStale
		}
		floor := maxInt64(d.Time, decision.TimeFloor)
		if decision.Deadline.Valid && floor >= decision.Deadline.Int64 {
			return ErrRouteExpired
		}
		rows, err := q.DecideBatchEffectDisposition(ctx, db.DecideBatchEffectDispositionParams{
			Disposition: d.Kind, ResultReference: d.ResultReference, RouteRevision: d.RouteRevision,
			TimeFloor: floor, DecisionID: d.DecisionID,
			ExpectedRevision: d.ExpectedRevision,
		})
		if err != nil {
			return err
		}
		if rows != 1 {
			return ErrRouteStale
		}
		return nil
	})
}

func decisionHops(raw string) ([]RouteHop, error) {
	var hops []RouteHop
	if err := json.Unmarshal([]byte(raw), &hops); err != nil || len(hops) == 0 || len(hops) > MaxQuestionRouteHops {
		return nil, fmt.Errorf("resume: invalid decision route history: %w", ErrValidation)
	}
	return hops, nil
}

// ForwardDecisionRoute moves an undecided effect_unknown decision from its
// current assignee to that session's verified parent. The old assignee stays
// a reached hop and may still read; only the new assignee may decide.
func (r EffectRecorder) ForwardDecisionRoute(ctx context.Context, decisionID string, expectedRevision int64, actor, to RoutePrincipal, endpoint string, at int64) error {
	if decisionID == "" || expectedRevision <= 0 || at <= 0 || !endpointOK(endpoint) || endpoint == EndpointInvokingProcess || actor == to {
		return fmt.Errorf("resume: invalid decision forward: %w", ErrValidation)
	}
	if expectedRevision == math.MaxInt64 {
		return ErrOverflow
	}
	if err := validateRoutePrincipal(actor); err != nil {
		return err
	}
	if err := validateRoutePrincipal(to); err != nil {
		return err
	}
	if to.Kind != "session" {
		return ErrRouteUnauthorized
	}
	return effectTx(ctx, r.Conn, func(q *db.Queries) error {
		decision, err := q.GetBatchEffectDecisionByID(ctx, decisionID)
		if err != nil {
			return err
		}
		if decision.DecisionKind != EffectDecisionKind {
			return ErrEffectMismatch
		}
		if decision.AssigneeKind != actor.Kind || decision.AssigneeID != actor.ID {
			return ErrRouteUnauthorized
		}
		if decision.RouteRevision != expectedRevision {
			return ErrRouteStale
		}
		if decision.Disposition != "" {
			return ErrConflict
		}
		floor, err := effectiveTime(at, decision.TimeFloor)
		if err != nil {
			return err
		}
		if decision.Deadline.Valid && floor >= decision.Deadline.Int64 {
			return ErrRouteExpired
		}
		if actor.Kind != "session" {
			return ErrRouteUnauthorized
		}
		current, err := readRoutedSession(ctx, q, actor.ID)
		if err != nil {
			return err
		}
		if !current.parent.Valid || current.parent.String != to.ID {
			return ErrRouteNotReached
		}
		op, err := q.GetBatchEffectOperation(ctx, db.GetBatchEffectOperationParams{
			RootID: decision.RootID, NodeID: decision.NodeID, LogicalToken: decision.LogicalToken,
			StepOrdinal: decision.StepOrdinal, OperationOrdinal: decision.OperationOrdinal,
		})
		if err != nil {
			return err
		}
		ok, err := reachedSession(ctx, q, op.OwnerSessionID, to.ID)
		if err != nil {
			return err
		}
		if !ok {
			return ErrRouteUnauthorized
		}
		hops, err := decisionHops(decision.ReachedHopsJson)
		if err != nil {
			return err
		}
		for _, hop := range hops {
			if samePrincipal(hop, to) {
				return ErrRouteNotReached
			}
		}
		if len(hops) >= MaxQuestionRouteHops {
			return ErrAskCap
		}
		encoded, err := json.Marshal(append(hops, RouteHop{Kind: to.Kind, ID: to.ID, EndpointKind: endpoint}))
		if err != nil {
			return err
		}
		rows, err := q.ForwardBatchEffectDecision(ctx, db.ForwardBatchEffectDecisionParams{
			RouteRevision: expectedRevision + 1, AssigneeKind: to.Kind, AssigneeID: to.ID,
			EndpointKind: endpoint, ReachedHopsJson: string(encoded), TimeFloor: floor,
			DecisionID: decisionID, ExpectedRevision: expectedRevision,
		})
		if err != nil {
			return err
		}
		if rows != 1 {
			return ErrRouteStale
		}
		return nil
	})
}

// ReadDecisionByHop returns the decision to a principal that was actually
// reached by it; a session hop is rechecked against the ownership chain.
func (r EffectRecorder) ReadDecisionByHop(ctx context.Context, decisionID string, principal RoutePrincipal) (db.BatchEffectDecision, error) {
	if decisionID == "" {
		return db.BatchEffectDecision{}, ErrValidation
	}
	if err := validateRoutePrincipal(principal); err != nil {
		return db.BatchEffectDecision{}, err
	}
	var out db.BatchEffectDecision
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		decision, err := q.GetBatchEffectDecisionByID(ctx, decisionID)
		if err != nil {
			return err
		}
		if decision.RouteRevision == 0 {
			return ErrRouteNotReached
		}
		hops, err := decisionHops(decision.ReachedHopsJson)
		if err != nil {
			return err
		}
		reached := false
		for _, hop := range hops {
			reached = reached || samePrincipal(hop, principal)
		}
		if !reached {
			return ErrRouteNotReached
		}
		if principal.Kind == "session" {
			op, err := q.GetBatchEffectOperation(ctx, db.GetBatchEffectOperationParams{
				RootID: decision.RootID, NodeID: decision.NodeID, LogicalToken: decision.LogicalToken,
				StepOrdinal: decision.StepOrdinal, OperationOrdinal: decision.OperationOrdinal,
			})
			if err != nil {
				return err
			}
			ok, err := reachedSession(ctx, q, op.OwnerSessionID, principal.ID)
			if err != nil {
				return err
			}
			if !ok {
				return ErrRouteUnauthorized
			}
		}
		out = decision
		return nil
	})
	return out, err
}
