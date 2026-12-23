// Package portable produces versioned, bounded, self-describing images of a
// parked batch root so another process could resume it. Dormant by design:
// nothing in production calls it, nothing starts a provider and nothing
// adopts a root. It reads existing stored facts through one read-only
// transaction; restore-side writes stay in the existing resume/delivery
// helpers (resume.EffectRecorder, the batch delivery stores).
package portable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/store/db"
)

// ImageVersion is the explicit schema version of the portable image.
const ImageVersion = 1

var (
	ErrImageAbsent     = errors.New("portable image: root absent")
	ErrImageUnreadable = errors.New("portable image: read error")
	ErrImageCorrupt    = errors.New("portable image: corrupt")
)

// AbsentError reports the root row is missing: a distinct fact from a
// failed read.
type AbsentError struct{ Owner, Root string }

func (e *AbsentError) Error() string {
	return fmt.Sprintf("%s: owner %s root %s", ErrImageAbsent.Error(), e.Owner, e.Root)
}
func (e *AbsentError) Is(target error) bool { return target == ErrImageAbsent }

// UnreadableError reports a read failure inside the snapshot. It is never
// converted into an empty image.
type UnreadableError struct {
	Part string
	Err  error
}

func (e *UnreadableError) Error() string {
	return fmt.Sprintf("%s: %s: %v", ErrImageUnreadable.Error(), e.Part, e.Err)
}
func (e *UnreadableError) Is(target error) bool { return target == ErrImageUnreadable }
func (e *UnreadableError) Unwrap() error        { return e.Err }

// CorruptError reports stored image data that fails validation, with the
// exact part that failed.
type CorruptError struct{ Part, Detail string }

func (e *CorruptError) Error() string {
	return fmt.Sprintf("%s: %s: %s", ErrImageCorrupt.Error(), e.Part, e.Detail)
}
func (e *CorruptError) Is(target error) bool { return target == ErrImageCorrupt }

// Requirement is one participating requirement of the root: the stored
// batch_logic_definitions row (declared needs JSON, optional predicate
// source, definition version).
type Requirement struct {
	NodeID            string  `json:"node_id"`
	Name              string  `json:"name"`
	NeedsJSON         string  `json:"needs_json"`
	IfSource          *string `json:"if_source"`
	DefinitionVersion int64   `json:"definition_version"`
	Family            string  `json:"family,omitempty"`
	Outputs           string  `json:"outputs,omitempty"`
	Inputs            string  `json:"inputs,omitempty"`
	Env               string  `json:"env,omitempty"`
}

// Grant is one declared permission grant of the root's owning session
// (the stored session_permissions row).
type Grant struct {
	ID        string `json:"id"`
	ToolName  string `json:"tool_name"`
	Action    string `json:"action"`
	Path      string `json:"path"`
	Enabled   int64  `json:"enabled"`
	CreatedAt int64  `json:"created_at"`
}

// OperationImage is one stored operation intent and its outcome exactly as
// stored today.
type OperationImage struct {
	NodeID           string `json:"node_id"`
	Token            int64  `json:"token"`
	StepOrdinal      int64  `json:"step_ordinal"`
	OperationOrdinal int64  `json:"operation_ordinal"`
	PlanDigest       string `json:"plan_digest"`
	InputDigest      string `json:"input_digest"`
	AdapterName      string `json:"adapter_name"`
	AdapterVersion   string `json:"adapter_version"`
	IdempotencyKey   string `json:"idempotency_key"`
	State            string `json:"state"`
	RetryCount       int64  `json:"retry_count"`
	ResultJSON       string `json:"result_json"`
	DecisionID       string `json:"decision_id"`
	UpdatedAt        int64  `json:"updated_at"`
}

// StepImage is one stored whole-step plan identity.
type StepImage struct {
	NodeID      string `json:"node_id"`
	Token       int64  `json:"token"`
	StepOrdinal int64  `json:"step_ordinal"`
	PlanDigest  string `json:"plan_digest"`
	Budget      int64  `json:"budget"`
}

// QuestionImage is one stored parked question with its deadlines.
type QuestionImage struct {
	NodeID             string        `json:"node_id"`
	Token              int64         `json:"token"`
	QuestionSeq        int64         `json:"question_seq"`
	ChildSessionID     string        `json:"child_session_id"`
	AssistantMessageID string        `json:"assistant_message_id"`
	ToolCallID         string        `json:"tool_call_id"`
	CallPosition       int64         `json:"call_position"`
	Phase              string        `json:"phase"`
	RouteRevision      int64         `json:"route_revision"`
	ExpiresAt          sql.NullInt64 `json:"expires_at"`
	HardDeadline       sql.NullInt64 `json:"hard_deadline"`
	ResumeBy           sql.NullInt64 `json:"resume_by"`
	TimeFloor          sql.NullInt64 `json:"time_floor"`
	CreatedAt          int64         `json:"created_at"`
}

// AttemptImage is one stored resume attempt with its bounds.
type AttemptImage struct {
	NodeID              string        `json:"node_id"`
	Token               int64         `json:"token"`
	AttemptOrdinal      int64         `json:"attempt_ordinal"`
	BoundChildSessionID string        `json:"bound_child_session_id"`
	HardDeadlineUnix    sql.NullInt64 `json:"hard_deadline_unix"`
	LastQuestionSeq     sql.NullInt64 `json:"last_question_seq"`
	CreatedAt           int64         `json:"created_at"`
}

// ParkCursorImage is one stored adoption park cursor with its bounds.
type ParkCursorImage struct {
	NodeID     string `json:"node_id"`
	Token      int64  `json:"token"`
	DispatchID string `json:"dispatch_id"`
	Cursor     int64  `json:"cursor"`
	Steps      int64  `json:"steps"`
	Epoch      int64  `json:"epoch"`
}

// NodeImage is one node row (state, outcomes, notices, message links,
// deadlines, quotas, control flags, sequence floor) plus its stored ledger
// rows.
type NodeImage struct {
	db.BatchNode
	ProjectionSequenceFloor int64            `json:"projection_sequence_floor"`
	Operations              []OperationImage `json:"operations"`
	Steps                   []StepImage      `json:"steps"`
}

// ControlImage is one stored control request of the root.
type ControlImage struct{ db.BatchControlRequest }

// Image is the full self-describing image of one parked batch root.
type Image struct {
	Version           int                 `json:"version"`
	Owner             string              `json:"owner"`
	Root              string              `json:"root"`
	Mode              string              `json:"mode"`
	Profile           resume.RootProfile  `json:"profile"`
	ProfileFound      bool                `json:"profile_found"`
	RootSequenceFloor int64               `json:"root_sequence_floor"`
	Requirements      []Requirement       `json:"requirements"`
	Grants            []Grant             `json:"grants"`
	Nodes             []NodeImage         `json:"nodes"`
	Joins             []resume.JoinRecord `json:"joins"`
	Controls          []ControlImage      `json:"controls"`
	Questions         []QuestionImage     `json:"questions"`
	Attempts          []AttemptImage      `json:"attempts"`
	ParkCursors       []ParkCursorImage   `json:"park_cursors"`
}

// BuildImage assembles the image of one root in ONE read-only transaction.
// A missing root row is AbsentError; any failed read is UnreadableError and
// never an empty image.
func BuildImage(ctx context.Context, conn *sql.DB, owner, root string) (Image, error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Image{}, &UnreadableError{Part: "begin", Err: err}
	}
	defer tx.Rollback()
	img, _, err := buildImageTx(ctx, tx, owner, root)
	if err != nil {
		return Image{}, err
	}
	if err := tx.Commit(); err != nil {
		return Image{}, &UnreadableError{Part: "commit", Err: err}
	}
	return img, nil
}

// buildImageTx reads every image part on the caller's transaction and also
// returns the root's park ledger rows (ascending projection sequence), the
// park-image facts the Image alone does not expose. Any failed read is an
// UnreadableError and never a partial image.
func buildImageTx(ctx context.Context, tx *sql.Tx, owner, root string) (Image, []db.BatchParkImageRow, error) {
	q := db.New(tx)
	img := Image{Version: ImageVersion, Owner: owner, Root: root}
	rootRow, err := q.GetBatchRoot(ctx, db.GetBatchRootParams{RootID: root, OwnerSessionID: owner})
	if errors.Is(err, sql.ErrNoRows) {
		return Image{}, nil, &AbsentError{Owner: owner, Root: root}
	}
	if err != nil {
		return Image{}, nil, &UnreadableError{Part: "root", Err: err}
	}
	img.Mode = rootRow.Mode.String
	img.RootSequenceFloor = rootRow.RootSequence
	if img.Profile, img.ProfileFound, err = resume.ReadRootProfileTx(ctx, q, root); err != nil {
		return Image{}, nil, &UnreadableError{Part: "profile", Err: err}
	}
	nodes, err := q.ListBatchNodes(ctx, db.ListBatchNodesParams{RootID: root, OwnerSessionID: owner})
	if err != nil {
		return Image{}, nil, &UnreadableError{Part: "nodes", Err: err}
	}
	logic, err := q.ReadBatchLogicImage(ctx, owner, root)
	if err != nil {
		return Image{}, nil, &UnreadableError{Part: "logic", Err: err}
	}
	for _, d := range logic.Definitions {
		img.Requirements = append(img.Requirements, Requirement{
			NodeID: d.NodeID, Name: d.Name, NeedsJSON: d.NeedsJSON,
			IfSource: d.IfSource, DefinitionVersion: d.DefinitionVersion, Family: d.Family,
			Outputs: d.Outputs, Inputs: d.Inputs, Env: d.Env,
		})
	}
	sort.Slice(img.Requirements, func(i, j int) bool {
		return img.Requirements[i].NodeID < img.Requirements[j].NodeID
	})
	if img.Grants, err = readGrants(ctx, tx, owner); err != nil {
		return Image{}, nil, &UnreadableError{Part: "grants", Err: err}
	}
	if img.Nodes, err = assembleNodes(ctx, tx, owner, root, nodes); err != nil {
		return Image{}, nil, err
	}
	if img.Joins, err = readJoins(ctx, tx, owner, root); err != nil {
		return Image{}, nil, &UnreadableError{Part: "joins", Err: err}
	}
	if img.Controls, err = readControls(ctx, tx, owner, root); err != nil {
		return Image{}, nil, &UnreadableError{Part: "controls", Err: err}
	}
	if img.Questions, err = readQuestions(ctx, tx, owner, root); err != nil {
		return Image{}, nil, &UnreadableError{Part: "questions", Err: err}
	}
	if img.Attempts, err = readAttempts(ctx, tx, owner, root); err != nil {
		return Image{}, nil, &UnreadableError{Part: "attempts", Err: err}
	}
	if img.ParkCursors, err = readParkCursors(ctx, tx, root); err != nil {
		return Image{}, nil, &UnreadableError{Part: "park_cursors", Err: err}
	}
	ledger, err := q.ReadBatchParkImages(ctx, owner, root)
	if err != nil {
		return Image{}, nil, &UnreadableError{Part: "park_ledger", Err: err}
	}
	return img, ledger, nil
}

func readGrants(ctx context.Context, tx *sql.Tx, owner string) ([]Grant, error) {
	// A tree database has no grants table: grants stay in the shared store.
	var tables int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'session_permissions'`).Scan(&tables); err != nil {
		return nil, err
	}
	if tables == 0 {
		return []Grant{}, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, tool_name, action, path, created_at, enabled
FROM session_permissions WHERE session_id = ? ORDER BY id`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Grant{}
	for rows.Next() {
		var g Grant
		if err := rows.Scan(&g.ID, &g.ToolName, &g.Action, &g.Path, &g.CreatedAt, &g.Enabled); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

func assembleNodes(ctx context.Context, tx *sql.Tx, owner, root string, nodes []db.BatchNode) ([]NodeImage, error) {
	byID := make(map[string]db.BatchNode, len(nodes))
	children := make(map[string][]db.BatchNode, len(nodes))
	for _, n := range nodes {
		byID[n.NodeID] = n
		parent := n.ParentID.String
		children[parent] = append(children[parent], n)
	}
	ordered := make([]NodeImage, 0, len(nodes))
	seen := make(map[string]bool, len(nodes))
	var walk func(parent string) error
	walk = func(parent string) error {
		kids := children[parent]
		sort.Slice(kids, func(i, j int) bool { return kids[i].Ordinal < kids[j].Ordinal })
		for _, n := range kids {
			if seen[n.NodeID] {
				return &CorruptError{Part: "nodes", Detail: "cycle at " + n.NodeID}
			}
			seen[n.NodeID] = true
			ni := NodeImage{BatchNode: n, ProjectionSequenceFloor: n.ProjectionSequence}
			var err error
			if ni.Operations, err = readOperations(ctx, tx, owner, root, n.NodeID); err != nil {
				return &UnreadableError{Part: "operations", Err: err}
			}
			if ni.Steps, err = readSteps(ctx, tx, owner, root, n.NodeID); err != nil {
				return &UnreadableError{Part: "steps", Err: err}
			}
			ordered = append(ordered, ni)
			if err = walk(n.NodeID); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(""); err != nil {
		return nil, err
	}
	if len(ordered) != len(nodes) {
		return nil, &CorruptError{Part: "nodes", Detail: "unreachable node rows"}
	}
	return ordered, nil
}

func readOperations(ctx context.Context, tx *sql.Tx, owner, root, node string) ([]OperationImage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT node_id, logical_token, step_ordinal, operation_ordinal,
plan_digest, input_digest, adapter_name, adapter_version, idempotency_key, state,
retry_count, COALESCE(result_json, ''), updated_at
FROM batch_effect_operations
WHERE root_id = ? AND node_id = ? AND owner_session_id = ?
ORDER BY step_ordinal, operation_ordinal`, root, node, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []OperationImage{}
	for rows.Next() {
		var op OperationImage
		if err := rows.Scan(&op.NodeID, &op.Token, &op.StepOrdinal, &op.OperationOrdinal,
			&op.PlanDigest, &op.InputDigest, &op.AdapterName, &op.AdapterVersion,
			&op.IdempotencyKey, &op.State, &op.RetryCount, &op.ResultJSON, &op.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, op)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for i := range out {
		var decision string
		err := tx.QueryRowContext(ctx, `SELECT decision_id FROM batch_effect_decisions
WHERE root_id = ? AND node_id = ? AND logical_token = ? AND step_ordinal = ? AND operation_ordinal = ?`,
			root, node, out[i].Token, out[i].StepOrdinal, out[i].OperationOrdinal).Scan(&decision)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		out[i].DecisionID = decision
	}
	return out, nil
}

func readSteps(ctx context.Context, tx *sql.Tx, owner, root, node string) ([]StepImage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT node_id, logical_token, step_ordinal, plan_digest, budget
FROM batch_effect_steps
WHERE root_id = ? AND node_id = ? AND owner_session_id = ?
ORDER BY step_ordinal`, root, node, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []StepImage{}
	for rows.Next() {
		var s StepImage
		if err := rows.Scan(&s.NodeID, &s.Token, &s.StepOrdinal, &s.PlanDigest, &s.Budget); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// readJoins keeps the SAVED parent order (commit order, then call position
// within one generation); it never sorts by identifier.
func readJoins(ctx context.Context, tx *sql.Tx, owner, root string) ([]resume.JoinRecord, error) {
	rows, err := tx.QueryContext(ctx, `SELECT owner_session_id, assistant_message_id, tool_call_id, root_id,
node_id, logical_token, call_position, child_session_id, child_root_id, history_cursor, created_at,
COALESCE(delivery_receipt_message_id, ''), COALESCE(delivery_revision, 0),
COALESCE(receipt_assistant_message_id, ''), COALESCE(receipt_tool_call_id, ''), COALESCE(receipt_call_position, 0)
FROM batch_delegation_joins
WHERE owner_session_id = ? AND root_id = ?
ORDER BY created_at, call_position, tool_call_id, assistant_message_id`, owner, root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []resume.JoinRecord{}
	for rows.Next() {
		var j resume.JoinRecord
		if err := rows.Scan(&j.OwnerSessionID, &j.AssistantMessageID, &j.ToolCallID, &j.RootID,
			&j.NodeID, &j.Token, &j.CallPosition, &j.ChildSessionID, &j.ChildRootID,
			&j.HistoryCursor, &j.At, &j.ReceiptMessageID, &j.ReceiptRevision,
			&j.ReceiptAssistantMessageID, &j.ReceiptToolCallID, &j.ReceiptCallPosition); err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func readControls(ctx context.Context, tx *sql.Tx, owner, root string) ([]ControlImage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT request_id, owner_session_id, root_id, node_id, host_id,
operation, status, answer_code, answer_sequence, created_at, answered_at, runner_id
FROM batch_control_requests
WHERE owner_session_id = ? AND root_id = ?
ORDER BY created_at, request_id`, owner, root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ControlImage{}
	for rows.Next() {
		var c ControlImage
		if err := rows.Scan(&c.RequestID, &c.OwnerSessionID, &c.RootID, &c.NodeID, &c.HostID,
			&c.Operation, &c.Status, &c.AnswerCode, &c.AnswerSequence, &c.CreatedAt,
			&c.AnsweredAt, &c.RunnerID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func readQuestions(ctx context.Context, tx *sql.Tx, owner, root string) ([]QuestionImage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT node_id, logical_token, question_seq, child_session_id,
assistant_message_id, tool_call_id, call_position, phase, route_revision,
expires_at, hard_deadline, resume_by, time_floor, created_at
FROM batch_questions
WHERE owner_session_id = ? AND root_id = ?
ORDER BY node_id, question_seq`, owner, root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []QuestionImage{}
	for rows.Next() {
		var qu QuestionImage
		if err := rows.Scan(&qu.NodeID, &qu.Token, &qu.QuestionSeq, &qu.ChildSessionID,
			&qu.AssistantMessageID, &qu.ToolCallID, &qu.CallPosition, &qu.Phase, &qu.RouteRevision,
			&qu.ExpiresAt, &qu.HardDeadline, &qu.ResumeBy, &qu.TimeFloor, &qu.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, qu)
	}
	return out, rows.Err()
}

func readAttempts(ctx context.Context, tx *sql.Tx, owner, root string) ([]AttemptImage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT node_id, logical_token, attempt_ordinal,
bound_child_session_id, hard_deadline_unix, last_question_seq, created_at
FROM batch_resume_attempts
WHERE owner_session_id = ? AND root_id = ?
ORDER BY node_id, attempt_ordinal`, owner, root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AttemptImage{}
	for rows.Next() {
		var a AttemptImage
		if err := rows.Scan(&a.NodeID, &a.Token, &a.AttemptOrdinal, &a.BoundChildSessionID,
			&a.HardDeadlineUnix, &a.LastQuestionSeq, &a.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func readParkCursors(ctx context.Context, tx *sql.Tx, root string) ([]ParkCursorImage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT node_id, logical_token, dispatch_id, cursor, steps, epoch
FROM batch_adopt_park_cursors
WHERE root_id = ?
ORDER BY node_id, logical_token`, root)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ParkCursorImage{}
	for rows.Next() {
		var p ParkCursorImage
		if err := rows.Scan(&p.NodeID, &p.Token, &p.DispatchID, &p.Cursor, &p.Steps, &p.Epoch); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// EncodeImage serializes the image.
func EncodeImage(img Image) ([]byte, error) {
	data, err := json.Marshal(img)
	if err != nil {
		return nil, &CorruptError{Part: "encode", Detail: err.Error()}
	}
	return data, nil
}

// DecodeImage validates the full stored image data; any failed part yields
// a typed CorruptError naming the part.
func DecodeImage(data []byte) (Image, error) {
	var img Image
	if err := json.Unmarshal(data, &img); err != nil {
		return Image{}, &CorruptError{Part: "json", Detail: err.Error()}
	}
	if err := validateImage(img); err != nil {
		return Image{}, err
	}
	return img, nil
}

var effectStates = map[string]bool{"prepared": true, "dispatched": true, "recorded": true, "unknown": true}

func validateImage(img Image) error {
	if img.Version != ImageVersion {
		return &CorruptError{Part: "version", Detail: fmt.Sprintf("stored %d want %d", img.Version, ImageVersion)}
	}
	if img.Owner == "" || img.Root == "" {
		return &CorruptError{Part: "identity", Detail: "empty owner or root"}
	}
	if img.RootSequenceFloor < 1 {
		return &CorruptError{Part: "floor", Detail: "root sequence floor below 1"}
	}
	if img.ProfileFound && strings.TrimSpace(img.Profile.ScopeKey) == "" {
		return &CorruptError{Part: "profile", Detail: "empty scope key"}
	}
	byID := make(map[string]bool, len(img.Nodes))
	rootSeen := false
	for i := range img.Nodes {
		n := &img.Nodes[i]
		if n.NodeID == "" || n.RootID != img.Root || n.OwnerSessionID != img.Owner {
			return &CorruptError{Part: "node", Detail: "foreign node " + n.NodeID}
		}
		if byID[n.NodeID] {
			return &CorruptError{Part: "node", Detail: "duplicate " + n.NodeID}
		}
		byID[n.NodeID] = true
		if n.NodeID == img.Root {
			rootSeen = true
			if n.ParentID.Valid {
				return &CorruptError{Part: "node", Detail: "root has a parent"}
			}
		}
		if n.ProjectionSequenceFloor < 1 || n.ProjectionSequenceFloor != n.ProjectionSequence {
			return &CorruptError{Part: "floor", Detail: "node floor " + n.NodeID}
		}
		if err := validateOperations(img, n.Operations); err != nil {
			return err
		}
		for _, s := range n.Steps {
			if s.Token < 1 || s.StepOrdinal < 1 || len(s.PlanDigest) != 64 {
				return &CorruptError{Part: "step", Detail: "bad step " + n.NodeID}
			}
		}
	}
	if !rootSeen {
		return &CorruptError{Part: "node", Detail: "root row missing"}
	}
	for i := range img.Joins {
		j := &img.Joins[i]
		if j.OwnerSessionID != img.Owner || j.RootID != img.Root || j.NodeID == "" ||
			j.AssistantMessageID == "" || j.ToolCallID == "" || j.ChildSessionID == "" {
			return &CorruptError{Part: "join", Detail: "foreign or empty join " + j.NodeID}
		}
		if j.Token < 1 || j.CallPosition < 0 || j.HistoryCursor < 0 {
			return &CorruptError{Part: "join", Detail: "bad ordinals " + j.NodeID}
		}
		if j.At < 1 {
			return &CorruptError{Part: "join", Detail: "bad commit time " + j.NodeID}
		}
	}
	for i := range img.Controls {
		if img.Controls[i].RequestID == "" || img.Controls[i].RootID != img.Root {
			return &CorruptError{Part: "control", Detail: "foreign control request"}
		}
	}
	for i := range img.Questions {
		if img.Questions[i].NodeID == "" || img.Questions[i].QuestionSeq < 1 {
			return &CorruptError{Part: "question", Detail: "bad question row"}
		}
	}
	for i := range img.Attempts {
		if img.Attempts[i].NodeID == "" || img.Attempts[i].Token < 1 || img.Attempts[i].AttemptOrdinal < 1 {
			return &CorruptError{Part: "attempt", Detail: "bad attempt row"}
		}
	}
	for i := range img.ParkCursors {
		p := &img.ParkCursors[i]
		if p.NodeID == "" || p.Token < 1 || p.DispatchID == "" || p.Epoch < 1 ||
			p.Cursor < 0 || p.Steps < 0 || p.Cursor > p.Steps {
			return &CorruptError{Part: "cursor", Detail: "bad park cursor " + p.NodeID}
		}
	}
	return nil
}

func validateOperations(img Image, ops []OperationImage) error {
	for _, op := range ops {
		if op.Token < 1 || op.StepOrdinal < 1 || op.OperationOrdinal < 1 {
			return &CorruptError{Part: "operation", Detail: "bad ordinals " + op.NodeID}
		}
		if len(op.PlanDigest) != 64 || len(op.InputDigest) != 64 ||
			op.AdapterName == "" || op.AdapterVersion == "" {
			return &CorruptError{Part: "operation", Detail: "bad digests " + op.NodeID}
		}
		if !effectStates[op.State] {
			return &CorruptError{Part: "operation", Detail: "bad state " + op.State}
		}
		if op.State == "recorded" && op.ResultJSON == "" {
			return &CorruptError{Part: "operation", Detail: "recorded without result " + op.NodeID}
		}
		if op.State != "recorded" && op.ResultJSON != "" {
			return &CorruptError{Part: "operation", Detail: "result without recorded " + op.NodeID}
		}
		if op.DecisionID != "" && !strings.HasPrefix(op.DecisionID, "effect_unknown:") {
			return &CorruptError{Part: "operation", Detail: "bad decision " + op.NodeID}
		}
	}
	return nil
}
