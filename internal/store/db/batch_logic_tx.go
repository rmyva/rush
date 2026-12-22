package db

// batch_logic_tx.go is the PLAN-TX (P1c) hand-written transaction helper for
// batch logic persistence (joint plan #263 row 08). It owns the ONLY SQL the
// store uses for the three additive logic side tables, executes everything on
// the CALLER's transaction (never its own writer, never a nested writer), and
// accepts detached value rows — never engine trees, never borrowed maps.
// Every statement is fixed text executed through the same raw path as the
// generated layer, so the PdaBatch prepared-statement cache covers it once
// registered (registration happens at sessionbatch init; unregistered text
// still executes through the fallback).
//
// Layer rule: this file imports nothing from internal/session; callers pass
// plain strings and the detached row structs below.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

// ptrOrNull detaches a nullable column value into a *string copy.
func ptrOrNull(v sql.NullString) *string {
	if !v.Valid {
		return nil
	}
	s := v.String
	return &s
}

// BatchLogicContinueOnErrorVersion is the definition_version of a version-1
// definition that also declares continue_on_error. A reader that knows only
// version 1 refuses it rather than dropping the declaration.
const BatchLogicContinueOnErrorVersion = 2

// batchLogicExportsAnswerStep is added to the version of a definition that
// exports an answer: 3, or 4 with continue_on_error. Older readers refuse both.
const batchLogicExportsAnswerStep = 2

// batchLogicFamilyStep is added to the version of a matrix row: 5, or 6 with
// continue_on_error. Its needs_json is {"needs":[...],"family":{...}}; older
// readers refuse the version. A matrix row exports no answer.
const batchLogicFamilyStep = 4

// batchLogicValuesStep is added to the version of a row that declares frozen
// values: a producer's outputs, or a root's inputs (a row of the root node).
// Its needs_json is the object form; older readers refuse the version.
const batchLogicValuesStep = 8

// batchLogicEnvStep is added to the version of a row that declares a predicate
// environment: a leaf's own, or the root's default on the root's row. It stacks
// on the other steps; older readers refuse every version above 16.
const batchLogicEnvStep = 16

// batchLogicSteps removes the additive steps of a version.
func batchLogicSteps(version int64) (base int64, family, values, env bool) {
	if env = version > batchLogicEnvStep; env {
		version -= batchLogicEnvStep
	}
	if values = version > batchLogicValuesStep; values {
		version -= batchLogicValuesStep
	}
	if family = version > batchLogicFamilyStep; family {
		version -= batchLogicFamilyStep
	}
	return version, family, values, env
}

// BatchLogicDefinitionVersion is the definition_version of one definition.
func BatchLogicDefinitionVersion(continueOnError, exportsAnswer bool) int64 {
	version := int64(1)
	if continueOnError {
		version = BatchLogicContinueOnErrorVersion
	}
	if exportsAnswer {
		version += batchLogicExportsAnswerStep
	}
	return version
}

// BatchLogicDefinitionFlags reverses BatchLogicDefinitionVersion; known is
// false for a version this reader does not understand.
func BatchLogicDefinitionFlags(version int64) (continueOnError, exportsAnswer, known bool) {
	base, family, values, _ := batchLogicSteps(version)
	for _, c := range []bool{false, true} {
		for _, e := range []bool{false, true} {
			if BatchLogicDefinitionVersion(c, e) == base {
				// A row with values is never a matrix row nor an exporter.
				return c, e, (!family || !e) && (!values || !family && !e)
			}
		}
	}
	return false, false, false
}

// BatchLogicDefinitionRow is one durable logic leaf definition: the exact
// accepted name, declared needs (as a compact JSON array, "[]" when absent)
// and predicate source. NodeID is the engine-derived ordinal path and must
// already exist in batch_nodes when the row is written.
type BatchLogicDefinitionRow struct {
	NodeID    string
	Name      string
	NeedsJSON string
	// IfSource is the exact predicate source; nil means the leaf declared no
	// predicate (implicit guard only).
	IfSource          *string
	DefinitionVersion int64
	// Family is the encoded matrix family of one row; "" otherwise.
	Family string
	// Outputs is a producer's canonical declaration; Inputs is the root's
	// canonical inputs, on the root's own row. Env is the row's own predicate
	// environment.
	Outputs, Inputs, Env string
}

// WithValues returns the row declaring frozen values; "" for both changes
// nothing.
func (r BatchLogicDefinitionRow) WithValues(outputs, inputs string) BatchLogicDefinitionRow {
	if outputs != "" || inputs != "" {
		r.Outputs, r.Inputs = outputs, inputs
		r.DefinitionVersion += batchLogicValuesStep
	}
	return r
}

// WithEnv returns the row declaring a predicate environment; "" changes
// nothing.
func (r BatchLogicDefinitionRow) WithEnv(env string) BatchLogicDefinitionRow {
	if env != "" {
		r.Env = env
		r.DefinitionVersion += batchLogicEnvStep
	}
	return r
}

// InFamily returns the row as a member of family; "" changes nothing.
func (r BatchLogicDefinitionRow) InFamily(family string) BatchLogicDefinitionRow {
	if family != "" {
		r.Family = family
		r.DefinitionVersion += batchLogicFamilyStep
	}
	return r
}

// batchLogicParts is the object form of needs_json.
type batchLogicParts struct {
	Needs   json.RawMessage `json:"needs"`
	Family  json.RawMessage `json:"family,omitempty"`
	Outputs json.RawMessage `json:"outputs,omitempty"`
	Inputs  json.RawMessage `json:"inputs,omitempty"`
	Env     json.RawMessage `json:"env,omitempty"`
}

// splitParts separates a stored object-form needs_json into its parts.
func (r *BatchLogicDefinitionRow) splitParts() error {
	if _, _, known := BatchLogicDefinitionFlags(r.DefinitionVersion); !known {
		return nil // An unknown version stays as stored: its readers refuse it.
	}
	_, family, values, env := batchLogicSteps(r.DefinitionVersion)
	if !family && !values && !env {
		return nil
	}
	var stored batchLogicParts
	if err := json.Unmarshal([]byte(r.NeedsJSON), &stored); err != nil {
		return fmt.Errorf("batch logic: parts of %s: %w", r.NodeID, err)
	}
	hasValues := len(stored.Outputs) > 0 || len(stored.Inputs) > 0
	if len(stored.Needs) == 0 || family != (len(stored.Family) > 0) || values != hasValues || env != (len(stored.Env) > 0) {
		return fmt.Errorf("batch logic: parts of %s: needs_json does not match version %d", r.NodeID, r.DefinitionVersion)
	}
	r.NeedsJSON, r.Family = string(stored.Needs), string(stored.Family)
	r.Outputs, r.Inputs, r.Env = string(stored.Outputs), string(stored.Inputs), string(stored.Env)
	return nil
}

// BatchLogicDecisionRow is one closed decision: terminal outcome state
// (skipped or failed only), the typed non-sensitive reason code and the
// transition sequence that closed it.
type BatchLogicDecisionRow struct {
	NodeID           string
	OutcomeState     string
	Reason           string
	DecisionSequence int64
}

// BatchLogicAddDeltaRow is one explicit engine-created Add child at its
// accepted parent ordinal. The list is authoritative — additions are never
// inferred from counters, Changed views or map iteration.
type BatchLogicAddDeltaRow struct {
	NodeID  string
	Ordinal int64
}

const (
	batchLogicInsertDefinitionSQL = `INSERT INTO batch_logic_definitions
    (node_id, root_id, owner_session_id, item_name, needs_json, if_source, definition_version)
    VALUES (?, ?, ?, ?, ?, ?, ?)`
	batchLogicInsertDecisionSQL = `INSERT INTO batch_logic_decisions
    (node_id, root_id, owner_session_id, outcome_state, reason, decision_sequence)
    VALUES (?, ?, ?, ?, ?, ?)`
	batchLogicInsertDeltaSQL = `INSERT INTO batch_logic_add_delta
    (root_id, owner_session_id, sequence, node_id, ordinal)
    VALUES (?, ?, ?, ?, ?)`
	batchLogicReadDefinitionsSQL = `SELECT node_id, item_name, needs_json, if_source, definition_version
    FROM batch_logic_definitions WHERE owner_session_id = ? AND root_id = ?
    ORDER BY node_id`
	batchLogicReadDecisionsSQL = `SELECT node_id, outcome_state, reason, decision_sequence
    FROM batch_logic_decisions WHERE owner_session_id = ? AND root_id = ?
    ORDER BY node_id`
	batchLogicReadDeltaSQL = `SELECT sequence, node_id, ordinal
    FROM batch_logic_add_delta WHERE owner_session_id = ? AND root_id = ?
    ORDER BY sequence, ordinal, node_id`
)

// Register the fixed-text logic statements with the batch prepared-statement
// cache at package init, so PdaBatchEnsure prepares them together with the
// generated set (idempotent; see pda_batch_prepare.go).
func init() {
	for _, query := range []string{
		batchLogicInsertDefinitionSQL, batchLogicInsertDecisionSQL, batchLogicInsertDeltaSQL,
		batchLogicReadDefinitionsSQL, batchLogicReadDecisionsSQL, batchLogicReadDeltaSQL,
	} {
		PdbBatchRegisterSQL(query)
	}
}

// ApplyBatchLogicTx writes one root's definition rows, decision rows and Add
// delta rows on the caller's transaction. Empty inputs write nothing, so a
// legacy no-logic commit performs no INSERT at all. Any failure returns
// without side effects beyond the caller's transaction (which the caller
// rolls back), so no logic row, delta entry or decision can outlive a failed
// commit. Rows are inserted after the node rows of the same transaction:
// every foreign key target already exists.
func (q *Queries) ApplyBatchLogicTx(ctx context.Context, owner, root string, sequence int64,
	definitions []BatchLogicDefinitionRow, decisions []BatchLogicDecisionRow, delta []BatchLogicAddDeltaRow,
) error {
	for i := range definitions {
		d := &definitions[i]
		needs := d.NeedsJSON
		if needs == "" {
			needs = "[]"
		}
		if d.Family != "" || d.Outputs != "" || d.Inputs != "" || d.Env != "" {
			raw, err := json.Marshal(batchLogicParts{
				Needs: json.RawMessage(needs), Family: json.RawMessage(d.Family),
				Outputs: json.RawMessage(d.Outputs), Inputs: json.RawMessage(d.Inputs),
				Env: json.RawMessage(d.Env),
			})
			if err != nil {
				return fmt.Errorf("batch logic: definition %s: %w", d.NodeID, err)
			}
			needs = string(raw)
		}
		if _, err := q.PdbBatchRawExec(ctx, batchLogicInsertDefinitionSQL,
			d.NodeID, root, owner, d.Name, needs, d.IfSource, d.DefinitionVersion); err != nil {
			return fmt.Errorf("batch logic: definition %s: %w", d.NodeID, err)
		}
	}
	for i := range decisions {
		d := &decisions[i]
		if _, err := q.PdbBatchRawExec(ctx, batchLogicInsertDecisionSQL,
			d.NodeID, root, owner, d.OutcomeState, d.Reason, d.DecisionSequence); err != nil {
			return fmt.Errorf("batch logic: decision %s: %w", d.NodeID, err)
		}
	}
	for i := range delta {
		d := &delta[i]
		if _, err := q.PdbBatchRawExec(ctx, batchLogicInsertDeltaSQL,
			root, owner, sequence, d.NodeID, d.Ordinal); err != nil {
			return fmt.Errorf("batch logic: add delta %s: %w", d.NodeID, err)
		}
	}
	return nil
}

// ReadBatchLogicImage reads one root's complete logic image — definitions,
// decisions and the full Add delta — on the caller's READ transaction, so
// nodes, definitions, decisions and delta come from one consistent snapshot.
// Missing rows mean an empty image: legacy batches read back exactly what
// they wrote (nothing). A malformed needs_json is a storage fault and fails
// closed; it is never silently reinterpreted as "no needs".
func (q *Queries) ReadBatchLogicImage(ctx context.Context, owner, root string) (BatchLogicImage, error) {
	var image BatchLogicImage
	rows, err := q.PdbBatchRawQuery(ctx, batchLogicReadDefinitionsSQL, owner, root)
	if err != nil {
		return image, err
	}
	defer rows.Close()
	for rows.Next() {
		var d BatchLogicDefinitionRow
		var ifSource sql.NullString
		if err := rows.Scan(&d.NodeID, &d.Name, &d.NeedsJSON, &ifSource, &d.DefinitionVersion); err != nil {
			return image, err
		}
		d.IfSource = ptrOrNull(ifSource)
		if err := d.splitParts(); err != nil {
			return image, err
		}
		image.Definitions = append(image.Definitions, d)
	}
	if err := rows.Err(); err != nil {
		return image, err
	}
	rows.Close()
	rows, err = q.PdbBatchRawQuery(ctx, batchLogicReadDecisionsSQL, owner, root)
	if err != nil {
		return image, err
	}
	defer rows.Close()
	for rows.Next() {
		var d BatchLogicDecisionRow
		if err := rows.Scan(&d.NodeID, &d.OutcomeState, &d.Reason, &d.DecisionSequence); err != nil {
			return image, err
		}
		image.Decisions = append(image.Decisions, d)
	}
	if err := rows.Err(); err != nil {
		return image, err
	}
	rows.Close()
	rows, err = q.PdbBatchRawQuery(ctx, batchLogicReadDeltaSQL, owner, root)
	if err != nil {
		return image, err
	}
	defer rows.Close()
	for rows.Next() {
		var seq int64
		var d BatchLogicAddDeltaRow
		if err := rows.Scan(&seq, &d.NodeID, &d.Ordinal); err != nil {
			return image, err
		}
		image.Delta = append(image.Delta, BatchLogicDeltaEntry{Sequence: seq, NodeID: d.NodeID, Ordinal: d.Ordinal})
	}
	return image, rows.Err()
}

// BatchLogicDeltaEntry is one read-back Add delta entry with its committing
// transition sequence.
type BatchLogicDeltaEntry struct {
	Sequence int64
	NodeID   string
	Ordinal  int64
}

// BatchLogicImage is one root's complete durable logic state, read in one
// consistent transaction.
type BatchLogicImage struct {
	Definitions []BatchLogicDefinitionRow
	Decisions   []BatchLogicDecisionRow
	Delta       []BatchLogicDeltaEntry
}

// BatchLogicDefinitionsMatch reports whether the caller-carried definition
// set is EXACTLY the stored image: same node set (both directions — a
// duplicate or missing NodeID can never alias its way past the comparison),
// same name, needs JSON, if source and definition version per node. Used on
// every live attach, including empty-vs-nonempty payloads.
func BatchLogicDefinitionsMatch(image BatchLogicImage, defs []BatchLogicDefinitionRow) bool {
	stored := make(map[string]BatchLogicDefinitionRow, len(image.Definitions))
	for _, d := range image.Definitions {
		if _, dup := stored[d.NodeID]; dup {
			return false
		}
		stored[d.NodeID] = d
	}
	seen := make(map[string]bool, len(defs))
	for _, d := range defs {
		if seen[d.NodeID] {
			return false // duplicate caller row cannot alias a stored one
		}
		seen[d.NodeID] = true
		s, ok := stored[d.NodeID]
		if !ok || s.Name != d.Name || s.NeedsJSON != d.NeedsJSON ||
			s.DefinitionVersion != d.DefinitionVersion || s.Family != d.Family ||
			s.Outputs != d.Outputs || s.Inputs != d.Inputs || s.Env != d.Env ||
			(s.IfSource == nil) != (d.IfSource == nil) ||
			(d.IfSource != nil && *s.IfSource != *d.IfSource) {
			return false
		}
	}
	return len(seen) == len(stored)
}

// BatchLogicSubmitDefinitionsMatch compares the caller-carried definition
// set of an identical Submit REPLAY against the stored definitions that the
// ORIGINAL Submit created: definitions whose nodes were introduced by a
// later Add (recorded in the durable Add delta) are excluded from the
// expected set, so replaying the Submit after a logic Add succeeds instead
// of facing the whole expanded durable image. Everything else — both
// directions, duplicates, version, if source — is the exact comparison of
// BatchLogicDefinitionsMatch, so a divergent Submit payload (or a caller
// smuggling an Add leaf's definition into the Submit replay) still fails.
func BatchLogicSubmitDefinitionsMatch(image BatchLogicImage, defs []BatchLogicDefinitionRow) bool {
	added := make(map[string]bool, len(image.Delta))
	for _, d := range image.Delta {
		added[d.NodeID] = true
	}
	original := make([]BatchLogicDefinitionRow, 0, len(image.Definitions))
	for _, d := range image.Definitions {
		if !added[d.NodeID] {
			original = append(original, d)
		}
	}
	return BatchLogicDefinitionsMatch(BatchLogicImage{Definitions: original}, defs)
}

// NeedsList decodes one definition row's needs_json; an empty array returns
// nil. Invalid JSON is a fault, never an empty list.
func (r BatchLogicDefinitionRow) NeedsList() ([]string, error) {
	if r.NeedsJSON == "" || r.NeedsJSON == "[]" {
		return nil, nil
	}
	var needs []string
	if err := json.Unmarshal([]byte(r.NeedsJSON), &needs); err != nil {
		return nil, err
	}
	return needs, nil
}
