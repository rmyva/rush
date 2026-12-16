package resume

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

const (
	EffectPrepared     = "prepared"
	EffectDispatched   = "dispatched"
	EffectRecorded     = "recorded"
	EffectUnknown      = "unknown"
	EffectDecisionKind = "effect_unknown"
)

var (
	ErrEffectMismatch        = errors.New("resume: effect operation identity mismatch")
	ErrEffectDispatched      = errors.New("resume: effect operation intent already exists")
	ErrEffectNotPrepared     = errors.New("resume: effect operation was not dispatched")
	ErrEffectResultConflict  = errors.New("resume: effect result conflicts with the durable one")
	ErrEffectUnknownOutcome  = errors.New("resume: effect outcome is unknown")
	ErrEffectRetryExhausted  = errors.New("resume: effect retry budget exhausted")
	ErrEffectBindingMismatch = errors.New("resume: effect operation does not match the reserved node")
	ErrEffectStepMismatch    = errors.New("resume: step plan identity mismatch")
	ErrJoinBindingMismatch   = errors.New("resume: delegation join does not match the reserved tree or history")
	ErrJoinConflict          = errors.New("resume: delegation join conflicts with the recorded one")
)

const MaxEffectRetries = 1

func AdapterIdentity(family, tool string) string { return family + "\x1f" + tool }

func SplitAdapterIdentity(v string) (family, tool string) {
	for i := len(v) - 1; i >= 0; i-- {
		if v[i] == '\x1f' {
			return v[:i], v[i+1:]
		}
	}
	return v, ""
}

type Operation struct {
	RootID           string
	NodeID           string
	OwnerSessionID   string
	Token            int64
	StepOrdinal      int64
	OperationOrdinal int64
	PlanDigest       string
	InputDigest      string
	AdapterName      string
	AdapterVersion   string
	IdempotencyKey   string
	At               int64
}

type EffectRecord struct {
	Operation  Operation
	State      string
	RetryCount int64
	Result     *jobbatch.Result
	DecisionID string
}

type StepPlanRecord struct {
	RootID         string
	NodeID         string
	OwnerSessionID string
	Token          int64
	StepOrdinal    int64
	PlanDigest     string
	Budget         int
	At             int64
}

type JoinKey struct {
	OwnerSessionID     string
	AssistantMessageID string
	ToolCallID         string
	CallPosition       int64
}

type Join struct {
	JoinKey
	RootID         string
	NodeID         string
	Token          int64
	ChildSessionID string
	ChildRootID    string
	HistoryCursor  int64
	At             int64
}

type JoinRecord struct {
	Join
	ReceiptMessageID          string
	ReceiptRevision           int64
	ReceiptAssistantMessageID string
	ReceiptToolCallID         string
	ReceiptCallPosition       int64
}

type EffectRecorder struct{ Conn *sql.DB }

func isDigest(v string) bool {
	if len(v) != 64 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

func validateOperation(op Operation) error {
	for _, f := range []struct{ field, value string }{
		{"root_id", op.RootID},
		{"node_id", op.NodeID},
		{"owner_session_id", op.OwnerSessionID},
		{"adapter_name", op.AdapterName},
		{"adapter_version", op.AdapterVersion},
	} {
		if err := validID(f.field, f.value, MaxIDBytes); err != nil {
			return err
		}
	}
	if op.Token < 0 || op.StepOrdinal <= 0 || op.OperationOrdinal <= 0 {
		return fmt.Errorf("resume: effect ordinals: %w", ErrValidation)
	}
	if !isDigest(op.PlanDigest) || !isDigest(op.InputDigest) {
		return fmt.Errorf("resume: effect digests: %w", ErrValidation)
	}
	if len(op.IdempotencyKey) > MaxIDBytes {
		return fmt.Errorf("resume: idempotency_key: %w", ErrValidation)
	}
	if op.At <= 0 {
		return fmt.Errorf("resume: effect created_at: %w", ErrValidation)
	}
	return nil
}

func sameIntent(row db.BatchEffectOperation, op Operation) bool {
	return row.OwnerSessionID == op.OwnerSessionID &&
		row.PlanDigest == op.PlanDigest && row.InputDigest == op.InputDigest &&
		row.AdapterName == op.AdapterName && row.AdapterVersion == op.AdapterVersion &&
		row.IdempotencyKey == op.IdempotencyKey
}

func decisionID(op Operation) string {
	return fmt.Sprintf("%s:%s:%s:%d:%d:%d", EffectDecisionKind,
		op.RootID, op.NodeID, op.Token, op.StepOrdinal, op.OperationOrdinal)
}

func recordFrom(row db.BatchEffectOperation, decision sql.NullString) (EffectRecord, error) {
	rec := EffectRecord{
		State:      row.State,
		RetryCount: row.RetryCount,
		Operation: Operation{
			RootID: row.RootID, NodeID: row.NodeID, OwnerSessionID: row.OwnerSessionID,
			Token: row.LogicalToken, StepOrdinal: row.StepOrdinal, OperationOrdinal: row.OperationOrdinal,
			PlanDigest: row.PlanDigest, InputDigest: row.InputDigest,
			AdapterName: row.AdapterName, AdapterVersion: row.AdapterVersion,
			IdempotencyKey: row.IdempotencyKey, At: row.CreatedAt,
		},
		DecisionID: decision.String,
	}
	if !row.ResultJson.Valid {
		return rec, nil
	}
	var result jobbatch.Result
	if err := json.Unmarshal([]byte(row.ResultJson.String), &result); err != nil {
		return EffectRecord{}, fmt.Errorf("resume: stored effect result: %w", ErrValidation)
	}
	rec.Result = &result
	return rec, nil
}

func getOperation(ctx context.Context, q *db.Queries, op Operation) (db.BatchEffectOperation, sql.NullString, error) {
	row, err := q.GetBatchEffectOperation(ctx, db.GetBatchEffectOperationParams{
		RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
		StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return db.BatchEffectOperation{}, sql.NullString{}, fmt.Errorf("resume: no effect operation: %w", ErrValidation)
	}
	if err != nil {
		return db.BatchEffectOperation{}, sql.NullString{}, err
	}
	decision, err := q.GetBatchEffectDecision(ctx, db.GetBatchEffectDecisionParams{
		RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
		StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return row, sql.NullString{}, nil
	}
	if err != nil {
		return db.BatchEffectOperation{}, sql.NullString{}, err
	}
	return row, sql.NullString{String: decision.DecisionID, Valid: true}, nil
}

func effectTx(ctx context.Context, conn *sql.DB, run func(*db.Queries) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := run(db.New(tx)); err != nil {
		return err
	}
	return tx.Commit()
}

func bindOperationNode(ctx context.Context, q *db.Queries, op Operation) (Operation, error) {
	node, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: op.RootID, NodeID: op.NodeID, OwnerSessionID: op.OwnerSessionID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return Operation{}, fmt.Errorf("resume: no reserved node %s/%s for owner %s: %w",
			op.RootID, op.NodeID, op.OwnerSessionID, ErrEffectBindingMismatch)
	}
	if err != nil {
		return Operation{}, err
	}
	if node.Token <= 0 {
		return Operation{}, fmt.Errorf("resume: node %s has no logical token: %w", op.NodeID, ErrEffectBindingMismatch)
	}
	if op.Token == 0 {
		op.Token = node.Token
		return op, nil
	}
	if op.Token != node.Token {
		return Operation{}, fmt.Errorf("resume: operation token %d != node token %d: %w",
			op.Token, node.Token, ErrEffectBindingMismatch)
	}
	return op, nil
}

func (r EffectRecorder) RecordStepPlan(ctx context.Context, rec StepPlanRecord) (StepPlanRecord, error) {
	if _, err := r.RecordStepPlanWithJoins(ctx, rec, nil); err != nil {
		return StepPlanRecord{}, err
	}
	return rec, nil
}

func (r EffectRecorder) RecordStepPlanWithJoins(ctx context.Context, rec StepPlanRecord, joins []Join) ([]JoinRecord, error) {
	for _, f := range []struct{ field, value string }{
		{"root_id", rec.RootID},
		{"node_id", rec.NodeID},
		{"owner_session_id", rec.OwnerSessionID},
	} {
		if err := validID(f.field, f.value, MaxIDBytes); err != nil {
			return nil, err
		}
	}
	if rec.Token <= 0 || rec.StepOrdinal <= 0 || rec.Budget < 0 || rec.At <= 0 {
		return nil, fmt.Errorf("resume: step plan ordinals: %w", ErrValidation)
	}
	if !isDigest(rec.PlanDigest) {
		return nil, fmt.Errorf("resume: step plan digest: %w", ErrValidation)
	}
	for _, j := range joins {
		if err := validateJoin(j); err != nil {
			return nil, err
		}
	}
	var records []JoinRecord
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		rows := make([]db.BatchDelegationJoin, len(joins))
		fresh := make([]bool, len(joins))
		for i, j := range joins {
			existing, err := q.GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
				OwnerSessionID: j.OwnerSessionID, AssistantMessageID: j.AssistantMessageID,
				ToolCallID: j.ToolCallID, CallPosition: j.CallPosition,
			})
			if errors.Is(err, sql.ErrNoRows) {
				if err := bindJoinTree(ctx, q, j); err != nil {
					return err
				}
				fresh[i] = true
				continue
			}
			if err != nil {
				return err
			}
			if !sameJoin(existing, j) {
				return ErrJoinConflict
			}
			rows[i] = existing
		}
		if _, err := q.InsertBatchEffectStep(ctx, db.InsertBatchEffectStepParams{
			RootID: rec.RootID, NodeID: rec.NodeID, OwnerSessionID: rec.OwnerSessionID,
			LogicalToken: rec.Token, StepOrdinal: rec.StepOrdinal,
			PlanDigest: rec.PlanDigest, Budget: int64(rec.Budget),
			CreatedAt: rec.At, UpdatedAt: rec.At,
		}); err != nil {
			return err
		}
		step, err := q.GetBatchEffectStep(ctx, db.GetBatchEffectStepParams{
			RootID: rec.RootID, NodeID: rec.NodeID,
			LogicalToken: rec.Token, StepOrdinal: rec.StepOrdinal,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: no step plan: %w", ErrValidation)
		}
		if err != nil {
			return err
		}
		if step.PlanDigest != rec.PlanDigest || step.Budget != int64(rec.Budget) ||
			step.OwnerSessionID != rec.OwnerSessionID {
			return fmt.Errorf("resume: step %s/%s token %d step %d: %w",
				rec.RootID, rec.NodeID, rec.Token, rec.StepOrdinal, ErrEffectStepMismatch)
		}
		for i, j := range joins {
			if fresh[i] {
				if _, err := q.InsertBatchDelegationJoin(ctx, db.InsertBatchDelegationJoinParams{
					OwnerSessionID: j.OwnerSessionID, AssistantMessageID: j.AssistantMessageID,
					ToolCallID: j.ToolCallID, RootID: j.RootID, NodeID: j.NodeID,
					LogicalToken: j.Token, CallPosition: j.CallPosition,
					ChildSessionID: j.ChildSessionID, ChildRootID: j.ChildRootID,
					HistoryCursor: j.HistoryCursor, CreatedAt: j.At,
				}); err != nil {
					return err
				}
				rows[i], err = q.GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
					OwnerSessionID: j.OwnerSessionID, AssistantMessageID: j.AssistantMessageID,
					ToolCallID: j.ToolCallID, CallPosition: j.CallPosition,
				})
				if err != nil {
					return err
				}
			}
		}
		records = make([]JoinRecord, len(rows))
		for i, row := range rows {
			records[i] = joinFrom(row)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

func (r EffectRecorder) PrepareEffect(ctx context.Context, op Operation) (EffectRecord, error) {
	if err := validateOperation(op); err != nil {
		return EffectRecord{}, err
	}
	var rec EffectRecord
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		resolved, err := bindOperationNode(ctx, q, op)
		if err != nil {
			return err
		}
		op = resolved
		rows, err := q.InsertBatchEffectOperation(ctx, db.InsertBatchEffectOperationParams{
			RootID: op.RootID, NodeID: op.NodeID, OwnerSessionID: op.OwnerSessionID,
			LogicalToken: op.Token, StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			PlanDigest: op.PlanDigest, InputDigest: op.InputDigest,
			AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			IdempotencyKey: op.IdempotencyKey, CreatedAt: op.At, UpdatedAt: op.At,
		})
		if err != nil {
			return err
		}
		row, decision, err := getOperation(ctx, q, op)
		if err != nil {
			return err
		}
		if rows == 0 && !sameIntent(row, op) {
			return fmt.Errorf("resume: operation %s/%s token %d step %d op %d: %w",
				op.RootID, op.NodeID, op.Token, op.StepOrdinal, op.OperationOrdinal, ErrEffectMismatch)
		}
		rec, err = recordFrom(row, decision)
		return err
	})
	if err != nil {
		return EffectRecord{}, err
	}
	return rec, nil
}

func (r EffectRecorder) DispatchEffect(ctx context.Context, op Operation) error {
	if err := validateOperation(op); err != nil {
		return err
	}
	if op.Token == 0 {
		return fmt.Errorf("resume: unresolved operation token: %w", ErrValidation)
	}
	return effectTx(ctx, r.Conn, func(q *db.Queries) error {
		rows, err := q.DispatchBatchEffectOperation(ctx, db.DispatchBatchEffectOperationParams{
			UpdatedAt: op.At, RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			InputDigest: op.InputDigest, IdempotencyKey: op.IdempotencyKey,
			OwnerSessionID: op.OwnerSessionID, PlanDigest: op.PlanDigest,
		})
		if err != nil || rows == 1 {
			return err
		}
		row, _, err := getOperation(ctx, q, op)
		if err != nil {
			return err
		}
		if !sameIntent(row, op) {
			return ErrEffectMismatch
		}
		return fmt.Errorf("resume: state %s: %w", row.State, ErrEffectDispatched)
	})
}

func (r EffectRecorder) RecordEffect(ctx context.Context, op Operation, result jobbatch.Result) error {
	if err := validateOperation(op); err != nil {
		return err
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return effectTx(ctx, r.Conn, func(q *db.Queries) error {
		rows, err := q.RecordBatchEffectOperation(ctx, db.RecordBatchEffectOperationParams{
			ResultJson: sql.NullString{String: string(data), Valid: true},
			UpdatedAt:  op.At, RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			InputDigest: op.InputDigest, IdempotencyKey: op.IdempotencyKey,
			OwnerSessionID: op.OwnerSessionID, PlanDigest: op.PlanDigest,
		})
		if err != nil || rows == 1 {
			return err
		}
		row, _, err := getOperation(ctx, q, op)
		if err != nil {
			return err
		}
		if !sameIntent(row, op) {
			return ErrEffectMismatch
		}
		switch row.State {
		case EffectRecorded:
			if row.ResultJson.Valid && row.ResultJson.String == string(data) {
				return nil
			}
			return ErrEffectResultConflict
		case EffectUnknown:
			if row.RetryCount > 0 {
				return fmt.Errorf("resume: retried unknown result not accepted: %w", ErrEffectUnknownOutcome)
			}
			return ErrEffectUnknownOutcome
		default:
			return fmt.Errorf("resume: state %s: %w", row.State, ErrEffectNotPrepared)
		}
	})
}

func (r EffectRecorder) ReconcileEffect(ctx context.Context, op Operation, result jobbatch.Result) error {
	if err := validateOperation(op); err != nil {
		return err
	}
	if op.Token == 0 {
		return fmt.Errorf("resume: unresolved operation token: %w", ErrValidation)
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return effectTx(ctx, r.Conn, func(q *db.Queries) error {
		rows, err := q.ReconcileBatchEffectOperation(ctx, db.ReconcileBatchEffectOperationParams{
			ResultJson: sql.NullString{String: string(data), Valid: true},
			UpdatedAt:  op.At, RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			InputDigest: op.InputDigest, IdempotencyKey: op.IdempotencyKey,
			OwnerSessionID: op.OwnerSessionID, PlanDigest: op.PlanDigest,
		})
		if err != nil || rows == 1 {
			return err
		}
		row, _, err := getOperation(ctx, q, op)
		if err != nil {
			return err
		}
		if !sameIntent(row, op) {
			return ErrEffectMismatch
		}
		switch row.State {
		case EffectRecorded:
			if row.ResultJson.Valid && row.ResultJson.String == string(data) {
				return nil
			}
			return ErrEffectResultConflict
		case EffectPrepared:
			return fmt.Errorf("resume: state %s: %w", row.State, ErrEffectNotPrepared)
		default:
			return fmt.Errorf("resume: reconcile refused in state %s", row.State)
		}
	})
}

func (r EffectRecorder) RetryEffect(ctx context.Context, op Operation) error {
	if err := validateOperation(op); err != nil {
		return err
	}
	if op.Token == 0 {
		return fmt.Errorf("resume: unresolved operation token: %w", ErrValidation)
	}
	return effectTx(ctx, r.Conn, func(q *db.Queries) error {
		rows, err := q.RetryBatchEffectOperation(ctx, db.RetryBatchEffectOperationParams{
			UpdatedAt: op.At, RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			MaxRetries:  MaxEffectRetries,
			AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			InputDigest: op.InputDigest, IdempotencyKey: op.IdempotencyKey,
			OwnerSessionID: op.OwnerSessionID, PlanDigest: op.PlanDigest,
		})
		if err != nil || rows == 1 {
			return err
		}
		row, _, err := getOperation(ctx, q, op)
		if err != nil {
			return err
		}
		if !sameIntent(row, op) {
			return ErrEffectMismatch
		}
		switch row.State {
		case EffectDispatched, EffectUnknown:
			if row.RetryCount >= MaxEffectRetries {
				return fmt.Errorf("resume: %d retries: %w", row.RetryCount, ErrEffectRetryExhausted)
			}
			return fmt.Errorf("resume: retry intent refused in state %s", row.State)
		case EffectRecorded:
			return ErrEffectResultConflict
		default:
			return fmt.Errorf("resume: state %s: %w", row.State, ErrEffectNotPrepared)
		}
	})
}

func (r EffectRecorder) RecordEffectUnknown(ctx context.Context, op Operation) (EffectRecord, error) {
	if err := validateOperation(op); err != nil {
		return EffectRecord{}, err
	}
	var rec EffectRecord
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		rows, err := q.MarkBatchEffectOperationUnknown(ctx, db.MarkBatchEffectOperationUnknownParams{
			UpdatedAt: op.At, RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			InputDigest: op.InputDigest, IdempotencyKey: op.IdempotencyKey,
			OwnerSessionID: op.OwnerSessionID, PlanDigest: op.PlanDigest,
		})
		if err != nil {
			return err
		}
		row, _, err := getOperation(ctx, q, op)
		if err != nil {
			return err
		}
		if !sameIntent(row, op) {
			return ErrEffectMismatch
		}
		if rows == 0 {
			switch row.State {
			case EffectUnknown:
			case EffectRecorded:
				return ErrEffectResultConflict
			case EffectPrepared:
				return fmt.Errorf("resume: state %s: %w", row.State, ErrEffectNotPrepared)
			default:
				return fmt.Errorf("resume: state %s: %w", row.State, ErrEffectDispatched)
			}
		}
		id := decisionID(op)
		if _, err := q.InsertBatchEffectDecision(ctx, db.InsertBatchEffectDecisionParams{
			RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
			DecisionID: id, AdapterName: op.AdapterName, AdapterVersion: op.AdapterVersion,
			CreatedAt: op.At,
		}); err != nil {
			return err
		}
		stored, err := q.GetBatchEffectDecision(ctx, db.GetBatchEffectDecisionParams{
			RootID: op.RootID, NodeID: op.NodeID, LogicalToken: op.Token,
			StepOrdinal: op.StepOrdinal, OperationOrdinal: op.OperationOrdinal,
		})
		if err != nil {
			return err
		}
		if stored.DecisionID != id || stored.DecisionKind != EffectDecisionKind {
			return fmt.Errorf("resume: decision %s: %w", stored.DecisionID, ErrEffectMismatch)
		}
		rec, err = recordFrom(row, sql.NullString{String: id, Valid: true})
		return err
	})
	if err != nil {
		return EffectRecord{}, err
	}
	return rec, nil
}

func validateJoin(j Join) error {
	for _, f := range []struct{ field, value string }{
		{"owner_session_id", j.OwnerSessionID},
		{"assistant_message_id", j.AssistantMessageID},
		{"tool_call_id", j.ToolCallID},
		{"root_id", j.RootID},
		{"node_id", j.NodeID},
		{"child_session_id", j.ChildSessionID},
	} {
		if err := validID(f.field, f.value, MaxIDBytes); err != nil {
			return err
		}
	}
	if j.Token <= 0 || j.CallPosition < 0 || j.HistoryCursor < 0 || j.At <= 0 {
		return fmt.Errorf("resume: join ordinals: %w", ErrValidation)
	}
	if len(j.ChildRootID) > MaxIDBytes {
		return fmt.Errorf("resume: child_root_id: %w", ErrValidation)
	}
	return nil
}

func bindJoinTree(ctx context.Context, q *db.Queries, j Join) error {
	node, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
		RootID: j.RootID, NodeID: j.NodeID, OwnerSessionID: j.OwnerSessionID,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("resume: no reserved node %s/%s for owner %s: %w",
			j.RootID, j.NodeID, j.OwnerSessionID, ErrJoinBindingMismatch)
	}
	if err != nil {
		return err
	}
	if node.Token != j.Token {
		return fmt.Errorf("resume: join token %d != node token %d: %w",
			j.Token, node.Token, ErrJoinBindingMismatch)
	}
	message, err := q.GetMessage(ctx, j.AssistantMessageID)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("resume: parent assistant message %s not found: %w",
			j.AssistantMessageID, ErrJoinBindingMismatch)
	}
	if err != nil {
		return err
	}
	if message.SessionID != j.OwnerSessionID || message.Role != "assistant" {
		return fmt.Errorf("resume: parent message %s is not an assistant message of %s: %w",
			j.AssistantMessageID, j.OwnerSessionID, ErrJoinBindingMismatch)
	}
	if !assistantCarriesCall(message.Parts, j.CallPosition, j.ToolCallID) {
		return fmt.Errorf("resume: parent message %s has no tool_call %s at position %d: %w",
			j.AssistantMessageID, j.ToolCallID, j.CallPosition, ErrJoinBindingMismatch)
	}
	if _, err := q.GetSessionByID(ctx, j.ChildSessionID); errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("resume: child session %s not found: %w", j.ChildSessionID, ErrJoinBindingMismatch)
	} else if err != nil {
		return err
	}
	if j.ChildRootID != "" {
		if _, err := q.GetBatchNode(ctx, db.GetBatchNodeParams{
			RootID: j.ChildRootID, NodeID: j.ChildRootID, OwnerSessionID: j.ChildSessionID,
		}); errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: child sub-batch root %s is not owned by child %s: %w",
				j.ChildRootID, j.ChildSessionID, ErrJoinBindingMismatch)
		} else if err != nil {
			return err
		}
	}
	count, err := q.CountMessagesBySession(ctx, j.OwnerSessionID)
	if err != nil {
		return err
	}
	if j.HistoryCursor > count {
		return fmt.Errorf("resume: history cursor %d exceeds %d parent messages: %w",
			j.HistoryCursor, count, ErrJoinBindingMismatch)
	}
	return nil
}

func toolResultAddressed(partsJSON, toolCallID string) bool {
	var parts []consumeWirePart
	if err := json.Unmarshal([]byte(partsJSON), &parts); err != nil {
		return false
	}
	for _, part := range parts {
		if part.Type == "tool_result" && part.Data.ToolCallID == toolCallID {
			return true
		}
	}
	return false
}

func joinFrom(row db.BatchDelegationJoin) JoinRecord {
	rec := JoinRecord{Join: Join{
		JoinKey: JoinKey{
			OwnerSessionID: row.OwnerSessionID, AssistantMessageID: row.AssistantMessageID,
			ToolCallID: row.ToolCallID, CallPosition: row.CallPosition,
		},
		RootID: row.RootID, NodeID: row.NodeID, Token: row.LogicalToken,
		ChildSessionID: row.ChildSessionID,
		ChildRootID:    row.ChildRootID, HistoryCursor: row.HistoryCursor, At: row.CreatedAt,
	}}
	if row.DeliveryReceiptMessageID.Valid {
		rec.ReceiptMessageID = row.DeliveryReceiptMessageID.String
		rec.ReceiptRevision = row.DeliveryRevision.Int64
	}
	if row.ReceiptAssistantMessageID.Valid {
		rec.ReceiptAssistantMessageID = row.ReceiptAssistantMessageID.String
		rec.ReceiptToolCallID = row.ReceiptToolCallID.String
		rec.ReceiptCallPosition = row.ReceiptCallPosition.Int64
	}
	return rec
}

func sameJoin(row db.BatchDelegationJoin, j Join) bool {
	return row.RootID == j.RootID && row.NodeID == j.NodeID && row.LogicalToken == j.Token &&
		row.CallPosition == j.CallPosition && row.ChildSessionID == j.ChildSessionID &&
		row.ChildRootID == j.ChildRootID && row.HistoryCursor == j.HistoryCursor
}

func (r EffectRecorder) RecordJoin(ctx context.Context, j Join) (JoinRecord, error) {
	if err := validateJoin(j); err != nil {
		return JoinRecord{}, err
	}
	var rec JoinRecord
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		if existing, err := q.GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
			OwnerSessionID: j.OwnerSessionID, AssistantMessageID: j.AssistantMessageID,
			ToolCallID: j.ToolCallID, CallPosition: j.CallPosition,
		}); err == nil {
			if !sameJoin(existing, j) {
				return ErrJoinConflict
			}
			rec = joinFrom(existing)
			return nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := bindJoinTree(ctx, q, j); err != nil {
			return err
		}
		rows, err := q.InsertBatchDelegationJoin(ctx, db.InsertBatchDelegationJoinParams{
			OwnerSessionID: j.OwnerSessionID, AssistantMessageID: j.AssistantMessageID,
			ToolCallID: j.ToolCallID, RootID: j.RootID, NodeID: j.NodeID,
			LogicalToken: j.Token, CallPosition: j.CallPosition,
			ChildSessionID: j.ChildSessionID, ChildRootID: j.ChildRootID,
			HistoryCursor: j.HistoryCursor, CreatedAt: j.At,
		})
		if err != nil {
			return err
		}
		row, err := q.GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
			OwnerSessionID: j.OwnerSessionID, AssistantMessageID: j.AssistantMessageID,
			ToolCallID: j.ToolCallID, CallPosition: j.CallPosition,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: no join: %w", ErrValidation)
		}
		if err != nil {
			return err
		}
		if rows == 0 && !sameJoin(row, j) {
			return ErrJoinConflict
		}
		rec = joinFrom(row)
		return nil
	})
	if err != nil {
		return JoinRecord{}, err
	}
	return rec, nil
}

func (r EffectRecorder) DeliverJoin(ctx context.Context, key JoinKey, receipt string, revision int64, generation JoinKey) (bool, error) {
	if err := validID("owner_session_id", key.OwnerSessionID, MaxIDBytes); err != nil {
		return false, err
	}
	if err := validID("assistant_message_id", key.AssistantMessageID, MaxIDBytes); err != nil {
		return false, err
	}
	if err := validID("tool_call_id", key.ToolCallID, MaxIDBytes); err != nil {
		return false, err
	}
	if err := validID("delivery_receipt_message_id", receipt, MaxIDBytes); err != nil {
		return false, err
	}
	if err := validID("receipt_assistant_message_id", generation.AssistantMessageID, MaxIDBytes); err != nil {
		return false, err
	}
	if err := validID("receipt_tool_call_id", generation.ToolCallID, MaxIDBytes); err != nil {
		return false, err
	}
	if revision <= 0 || generation.CallPosition < 0 {
		return false, fmt.Errorf("resume: delivery_revision: %w", ErrValidation)
	}
	replayed := false
	err := effectTx(ctx, r.Conn, func(q *db.Queries) error {
		row, err := q.GetBatchDelegationJoin(ctx, db.GetBatchDelegationJoinParams{
			OwnerSessionID: key.OwnerSessionID, AssistantMessageID: key.AssistantMessageID,
			ToolCallID: key.ToolCallID, CallPosition: key.CallPosition,
		})
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: no join: %w", ErrValidation)
		}
		if err != nil {
			return err
		}
		if row.DeliveryReceiptMessageID.Valid {
			if row.DeliveryReceiptMessageID.String != receipt || !row.ReceiptAssistantMessageID.Valid ||
				row.ReceiptAssistantMessageID.String != generation.AssistantMessageID ||
				row.ReceiptToolCallID.String != generation.ToolCallID ||
				row.ReceiptCallPosition.Int64 != generation.CallPosition {
				return ErrJoinConflict
			}
			replayed = true
			return nil
		}
		message, err := q.GetMessage(ctx, receipt)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("resume: receipt message %s not found: %w", receipt, ErrValidation)
		}
		if err != nil {
			return err
		}
		if message.SessionID != row.OwnerSessionID || message.Role != "tool" {
			return fmt.Errorf("resume: receipt %s is not a tool result of parent %s: %w",
				receipt, row.OwnerSessionID, ErrJoinBindingMismatch)
		}
		if !toolResultAddressed(message.Parts, row.ToolCallID) {
			return fmt.Errorf("resume: receipt %s does not answer call %s: %w",
				receipt, row.ToolCallID, ErrJoinBindingMismatch)
		}
		// Receipt ownership: the receipt tool result carries only the call id,
		// and distinct assistant messages may share one provider call id. The
		// receipt must be the result that follows the GENERATION's assistant
		// message in the owner history — the nearest preceding assistant
		// message carrying the generation's call at the generation's position
		// must be exactly the generation's assistant message — otherwise the
		// receipt belongs to a sibling generation and is never recorded here.
		if err := receiptOwnedByGeneration(ctx, q, row.OwnerSessionID, receipt, generation); err != nil {
			return err
		}
		rows, err := q.DeliverBatchDelegationJoin(ctx, db.DeliverBatchDelegationJoinParams{
			DeliveryReceiptMessageID:  sql.NullString{String: receipt, Valid: true},
			DeliveryRevision:          sql.NullInt64{Int64: revision, Valid: true},
			ReceiptAssistantMessageID: sql.NullString{String: generation.AssistantMessageID, Valid: true},
			ReceiptToolCallID:         sql.NullString{String: generation.ToolCallID, Valid: true},
			ReceiptCallPosition:       sql.NullInt64{Int64: generation.CallPosition, Valid: true},
			OwnerSessionID:            key.OwnerSessionID,
			AssistantMessageID:        key.AssistantMessageID,
			ToolCallID:                key.ToolCallID,
			CallPosition:              key.CallPosition,
		})
		if err != nil {
			return err
		}
		if rows == 0 {
			return ErrJoinConflict
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return replayed, nil
}
