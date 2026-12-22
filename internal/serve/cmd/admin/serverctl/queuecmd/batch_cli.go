package queuecmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/portable"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch/logic"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
)

var (
	batchCmd = &cobra.Command{
		Use:   "batch",
		Short: "Run and inspect durable job batches",
		Long: `Run a durable job batch from a spec and inspect or stop it by root id.

Commands: run (execute a spec file or stdin and wait), show (node tree for
a batch root), add (owner-process-only item addition), stop (queue a stop
request), validate (offline structural check, no authority attestation),
answer (store a person's answer to a question of a durable batch), resume
(continue a paused durable batch in a new process).
Served, answerable batches go through "rush api batch run".`,
		Example: `rush batch run < spec.json
rush batch show <root-id>
rush batch resume <root-id>
rush batch validate -f spec.json`,
	}
	batchRunCmd = &cobra.Command{
		Use: "run", Short: "Run a batch spec in this process and wait for it", Args: cobra.NoArgs, RunE: batchRun, Long: batchRunLong,
	}
	batchShowCmd = &cobra.Command{Use: "show <root-id|prefix>", Short: "Show the current node tree for a batch root", Args: cobra.ExactArgs(1), RunE: batchShow, Long: `Show the current node tree for a batch root. This reads a live snapshot;
an incomplete tree or unknown host status returns an error rather than a
partial tree. Use --json for structured output.`}
	batchAddCmd = &cobra.Command{Use: "add <root-or-parent>", Short: "Add items to a batch from inside its owner process", Args: cobra.ExactArgs(1), RunE: batchAdd, Long: `Add direct items to a batch from inside its owner process. The single
argument names a batch root or a nested batch parent (not a task leaf);
a leaf, unknown, ambiguous, or foreign node is refused. This command is
owner-process-only: a separate rush CLI process cannot access the owner's
runtime and cannot add items. The spec must contain batch items, encoded
as JSON or Ktav (the same schema as run). Appended task leaves may declare
P1 logic members: an author id (unique among the target's siblings), a
nonempty needs array of sibling ids, and an if predicate string. An
appended item may reference siblings that already exist on the target or
siblings appended in the same fragment; a name may never be reused,
whether it already exists or appears twice in one fragment. The fragment
is parsed and bound with the same strict compiler and typed diagnostics
as run; validation of the merged graph happens at admission in the owner
process.`, Example: `rush batch add <root-or-parent> --spec fragment.json
rush batch add <root-or-parent> --spec -`}
	batchStopCmd = &cobra.Command{Use: "stop <root-id|node-id>", Short: "Queue a stop request for a batch root or node", Args: cobra.ExactArgs(1), RunE: batchStop, Long: `Queue a request to stop a batch root or node. By default the result is
queued; --wait (up to 30s) waits for the owner acknowledgement. An
applied/accepted acknowledgement confirms the request was accepted, not
that the node or process has terminated. Inspect the batch with
rush batch show.

When the process that ran the batch is provably dead there is nobody to
acknowledge: the whole root is settled at once as interrupted (host_lost),
the owning session is told, and the command exits 0 with "stop settled"
(--json: state "settled"). A paused durable root is stopped only when every
started leaf is confirmed parked; otherwise it refuses rather than risk
terminating a live process. Answer and resume it, or let maintenance end it
after 7 days.

--remove deletes a finished batch instead: its nodes, its questions and any
accepted answer that was never used, which nothing else ever removes. It
cannot be undone and prints what it deleted; sessions and their messages are
kept. A batch that is live, held by a running process or still owes a result
is refused and nothing is written.`}
)

func batchApp(cmd *cobra.Command, owner bool, opts ...app.Option) (*app.App, error) {
	a, err := cmdkit.SetupAppWithOptions(cmd, append(cmdkit.McpAppOptions(cmd), opts...))
	if err != nil {
		return nil, err
	}
	if owner && !a.BatchOwnerRuntime() {
		a.Shutdown()
		return nil, errors.New("batch add is owner-process-only; use 'rush batch stop' from another process")
	}
	return a, nil
}

type batchRunResult struct {
	RootID         string               `json:"root_id"`
	OwnerSessionID string               `json:"owner_session_id"`
	State          string               `json:"state"`
	Leaves         []batchRunLeafResult `json:"leaves"`
}

type batchRunLeafResult struct {
	NodeID       string          `json:"node_id"`
	State        string          `json:"state"`
	Code         string          `json:"code"`
	Summary      string          `json:"summary"`
	Output       string          `json:"output"`
	OutputStatus string          `json:"output_status"`
	Details      json.RawMessage `json:"details,omitempty"`
	// Set only for a continue_on_error leaf whose failure was covered.
	OutcomeState string `json:"outcome_state,omitempty"`
	Tolerated    bool   `json:"tolerated,omitempty"`
}

func batchLeafResults(nodes []db.BatchNode, outputByNode, statusByNode map[string]string) []batchRunLeafResult {
	results := make([]batchRunLeafResult, 0)
	for _, node := range nodes {
		if node.Kind != "task" {
			continue
		}
		var details json.RawMessage
		if node.ResponseEnvelope.Valid {
			var envelope struct {
				Details json.RawMessage `json:"details"`
			}
			_ = json.Unmarshal([]byte(node.ResponseEnvelope.String), &envelope)
			details = envelope.Details
		}
		leaf := batchRunLeafResult{NodeID: node.NodeID, State: node.State, Code: node.OutcomeCode, Summary: node.OutcomeSummary, Output: outputByNode[node.NodeID], OutputStatus: statusByNode[node.NodeID], Details: details}
		if jobbatch.Tolerated(node.State, node.OutcomeState) {
			leaf.OutcomeState, leaf.Tolerated = node.OutcomeState, true
		}
		results = append(results, leaf)
	}
	return results
}

func batchRun(cmd *cobra.Command, _ []string) error {
	detach, _ := cmd.Flags().GetBool("detach")
	if detach {
		return errors.New("--detach is unsupported: no durable external host is available")
	}
	spec, depth, decl, err := parseBatchSpecWithDepthAndResumable(cmd)
	if err != nil {
		return err
	}
	// Refusals of the profile happen BEFORE any App or store is opened.
	durable, err := resolveBatchRunProfile(cmd, decl, spec)
	if err != nil {
		return err
	}
	fixture := batchQuestionsFixtureFrom(cmd)
	var options []app.Option
	if durable {
		if fixture != nil {
			fixture.DurableRequested = true
		}
		profile, err := batchParkResumeProfile()
		if err != nil {
			return batchDurableError(cmd, err)
		}
		options = append(options, app.WithBatchParkResume(profile))
	}
	a, err := batchApp(cmd, false, options...)
	if err != nil {
		return err
	}
	defer a.Shutdown()
	if !a.BatchOwnerRuntime() {
		return errors.New("batch run requires an owning runtime; detached execution is unavailable")
	}
	var caps appbatch.DurableBatchCapabilities
	if durable {
		caps = a.BatchDurableCapabilities()
		if fixture != nil && fixture.Capabilities != nil {
			caps = fixture.Capabilities
		}
		// Before the owner session is written.
		if err := appbatch.CheckDurableCapabilities(cmd.Context(), spec, caps); err != nil {
			return batchDurableError(cmd, err)
		}
	}
	id, _ := cmd.Flags().GetString("session")
	sess, err := a.BatchCLISession(cmd.Context(), id)
	if err != nil {
		return err
	}
	a.Permissions.AutoApproveSession(sess.ID)
	ctx, err := agent.WithAgentDepth(cmd.Context(), depth)
	if err != nil {
		return err
	}
	if _, err := agent.PersistSessionAgentDepth(ctx, a.Sessions, sess.ID, depth); err != nil {
		return err
	}
	var root string
	if durable {
		root, err = a.BatchSubmitDurable(ctx, sess.ID, spec, caps)
		if err != nil {
			return batchDurableError(cmd, err)
		}
		if fixture != nil {
			fixture.RootID = root
		}
	} else {
		root, err = a.BatchSubmitRefUnattended(ctx, sess.ID, spec)
		if err != nil {
			return err
		}
	}
	var stored db.BatchNode
	if durable {
		var paused *appbatch.LocalResumeResult
		stored, paused, err = a.BatchWaitDurable(cmd.Context(), sess.ID, root)
		if err == nil && paused != nil {
			// Handed off: not released, `batch resume` continues it.
			if err := renderBatchResume(cmd, *paused); err != nil {
				return err
			}
			return batchResumeOutcomeError(*paused)
		}
	} else {
		stored, err = a.BatchWait(cmd.Context(), sess.ID, root)
	}
	if err != nil {
		return err
	}
	nodes, outputs, statuses, err := a.BatchResult(cmd.Context(), sess.ID, root)
	if err != nil {
		return err
	}
	result := batchRunResult{RootID: root, OwnerSessionID: sess.ID, State: stored.State, Leaves: batchLeafResults(nodes, outputs, statuses)}
	if j, _ := cmd.Flags().GetBool("json"); j {
		if err = json.NewEncoder(cmd.OutOrStdout()).Encode(result); err != nil {
			return err
		}
	} else {
		if _, err = fmt.Fprintf(cmd.OutOrStdout(), "batch %s %s\n", root, stored.State); err != nil {
			return err
		}
		for _, leaf := range result.Leaves {
			if _, err = fmt.Fprintf(cmd.OutOrStdout(), "%s\n", batchLeafLine(leaf)); err != nil {
				return err
			}
		}
	}
	if err = a.BatchRelease(cmd.Context(), sess.ID, root); err != nil {
		return err
	}
	if stored.State != "completed" {
		return app.NewRunIncompleteError("batch", fmt.Sprintf("root state %s", stored.State))
	}
	return nil
}

// batchParkResumeProfile is the test seam for the profile of a durable run or
// resume; production always uses appbatch.LocalParkResume.
var batchParkResumeProfile = appbatch.LocalParkResume

// batchDurableError maps a refused capability of a durable request onto exit 8.
func batchDurableError(cmd *cobra.Command, err error) error {
	var refusal *appbatch.CapabilityRefusal
	if !errors.As(err, &refusal) {
		return err
	}
	if fixture := batchQuestionsFixtureFrom(cmd); fixture != nil {
		fixture.RefusalReason = refusal.Reason
	}
	return &batchQuestionsError{reason: unavailableReason(refusal.Reason, refusal.Cause), code: batchQuestionsExitUnavailable}
}

// unavailableReason names the refused capability. An older running build and a
// toolset that cannot be rebuilt add their cause: only the operator can act.
func unavailableReason(reason string, cause error) string {
	if cause != nil && (reason == appbatch.CapsReasonWritersIncompatible || reason == appbatch.CapsReasonBindingsUnavailable) {
		return "unavailable: " + reason + ": " + cause.Error()
	}
	return "unavailable: " + reason
}

// toleratedSuffix ends the text line of a tolerated leaf or node.
const toleratedSuffix = " outcome_state=failed tolerated=true"

// batchLeafLine renders one text leaf line. Available leaves keep the exact
// legacy shape; only not_started and expired append ` output_status=<value>`
// (their output is always empty).
func batchLeafLine(leaf batchRunLeafResult) string {
	line := fmt.Sprintf("%s %s code=%s summary=%s output=%s", leaf.NodeID, leaf.State, leaf.Code, leaf.Summary, leaf.Output)
	if leaf.OutputStatus == appbatch.BatchOutputNotStarted || leaf.OutputStatus == appbatch.BatchOutputExpired {
		line += fmt.Sprintf(" output_status=%s", leaf.OutputStatus)
	}
	if leaf.Tolerated {
		line += toleratedSuffix
	}
	return line
}

func batchReadStore(cmd *cobra.Command) (*session.BatchStore, *session.BatchLiveReader, *sql.DB, *sql.DB, func(), error) {
	cwd, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	dataDirFlag, _ := cmd.Flags().GetString("data-dir")
	dataDir, err := config.ResolveDataDirectory(cwd, dataDirFlag)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	conn, err := db.Connect(cmd.Context(), dataDir)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	read, err := db.ConnectRead(cmd.Context(), dataDir)
	if err != nil {
		_ = db.ReleaseConn(conn)
		return nil, nil, nil, nil, nil, err
	}
	closeStore := func() { _ = db.ReleaseConn(read); _ = db.ReleaseConn(conn) }
	return session.NewBatchStore(conn), session.NewBatchLiveReader(db.New(read), dataDir), read, conn, closeStore, nil
}

type (
	batchShowNode struct {
		NodeID   string `json:"node_id"`
		ParentID string `json:"parent_id"`
		Depth    int    `json:"depth"`
		Kind     string `json:"kind"`
		State    string `json:"state"`
		// Set only for a tolerated leaf.
		OutcomeState string `json:"outcome_state,omitempty"`
		Tolerated    bool   `json:"tolerated,omitempty"`
	}
	batchShowTree struct {
		RootID         string          `json:"root_id"`
		OwnerSessionID string          `json:"owner_session_id"`
		HostID         string          `json:"host_id"`
		Incarnation    string          `json:"incarnation"`
		Complete       bool            `json:"complete"`
		Nodes          []batchShowNode `json:"nodes"`
		// Set only while a handed-off root waits for somebody to take it.
		Handoff *batchShowHandoff `json:"handoff,omitempty"`
		// Questions carries the whitelisted local-question projection and is
		// set ONLY when the authenticated scope may read at least one
		// persisted question; omitempty keeps the bytes otherwise identical.
		Questions []appbatch.LocalQuestion `json:"questions,omitempty"`
	}
)

// batchShowPrincipalChecked is the test seam for the local operator identity
// lookup; production always uses appbatch.LocalOperatorPrincipalChecked.
var batchShowPrincipalChecked = appbatch.LocalOperatorPrincipalChecked

func findBatchCLIIdentity(ctx context.Context, store *session.BatchStore, target string) (session.BatchCLIIdentity, string, error) {
	identity, nodeID, err := store.BatchCLIFind(ctx, target)
	if err != nil && strings.Contains(strings.ToLower(err.Error()), "no such table") {
		return session.BatchCLIIdentity{}, "", fmt.Errorf("batch tables are unavailable in the configured database: %w", err)
	}
	return identity, nodeID, err
}

func renderBatchShow(identity session.BatchCLIIdentity, level session.BatchLevelResult) (batchShowTree, error) {
	if !level.Complete {
		if level.Disappeared || errors.Is(level.Err, sql.ErrNoRows) {
			return batchShowTree{}, fmt.Errorf("batch not found or disposed: %s", identity.Root)
		}
		return batchShowTree{}, errors.New("batch tree is incomplete or host status unknown")
	}
	tree := batchShowTree{RootID: identity.Root, OwnerSessionID: identity.Owner, HostID: identity.Host, Incarnation: identity.Runner, Complete: level.Complete}
	for _, node := range level.Subtree {
		shown := batchShowNode{NodeID: node.NodeID, ParentID: node.ParentID, Depth: node.Depth, Kind: node.Kind, State: node.State}
		if node.Tolerated {
			shown.OutcomeState, shown.Tolerated = string(jobbatch.StateFailed), true
		}
		tree.Nodes = append(tree.Nodes, shown)
	}
	return tree, nil
}

// batchCLIQuestionScope uses only the local operator principal; persisted routes
// determine which questions it may read.
func batchCLIQuestionScope() appbatch.LocalQuestionScope {
	principal, err := batchShowPrincipalChecked()
	if err != nil {
		return appbatch.LocalQuestionScope{}
	}
	scope, err := appbatch.NewLocalQuestionScopeFromPrincipal(principal)
	if err != nil {
		return appbatch.LocalQuestionScope{}
	}
	return scope
}

// batchShowQuestionLines renders the show text questions section. An empty
// inbox renders NOTHING, so roots without persisted questions keep today's
// exact bytes.
func batchShowQuestionLines(qs []appbatch.LocalQuestion) []string {
	if len(qs) == 0 {
		return nil
	}
	lines := []string{"questions:"}
	for _, q := range qs {
		status := "read_only"
		if q.Actionable {
			status = "actionable"
		}
		lines = append(lines, fmt.Sprintf("  node=%s seq=%s token=%s status=%s deadline=%d", q.NodeID, q.Sequence, q.Token, status, q.Deadline))
		if q.QuestionText != "" {
			lines = append(lines, "    "+q.QuestionText)
		}
	}
	return lines
}

func batchShow(cmd *cobra.Command, args []string) error {
	store, reader, readConn, _, closeStore, err := batchReadStore(cmd)
	if err != nil {
		return err
	}
	defer closeStore()
	identity, nodeID, err := findBatchCLIIdentity(cmd.Context(), store, args[0])
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("batch not found: %s", args[0])
		}
		return err
	}
	if nodeID != identity.Root {
		return errors.New("batch show requires a root id or root prefix")
	}
	level := reader.BatchLevel(cmd.Context(), session.BatchLiveRef{OwnerSessionID: identity.Owner, RootID: identity.Root}, identity.Root)
	tree, err := renderBatchShow(identity, level)
	if err != nil {
		return err
	}
	if tree.Handoff, err = batchShowHandoffOf(cmd.Context(), readConn, identity); err != nil {
		return err
	}
	// Read-only question inbox: the read handle only (never the writer, no
	// migration), zero scope renders nothing at all.
	if scope := batchCLIQuestionScope(); !scope.IsZero() {
		questions, _, err := appbatch.ReadLocalRootQuestions(cmd.Context(), readConn, scope, identity.Root, resume.LocalInboxMax)
		if err != nil {
			return err
		}
		if len(questions) > 0 {
			tree.Questions = questions
		}
	}
	if j, _ := cmd.Flags().GetBool("json"); j {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(tree)
	}
	if _, err = fmt.Fprintf(cmd.OutOrStdout(), "owner_session_id=%s host_id=%s incarnation=%s\n", identity.Owner, identity.Host, identity.Runner); err != nil {
		return err
	}
	if h := tree.Handoff; h != nil {
		if _, err = fmt.Fprintf(cmd.OutOrStdout(), "handed off, not taken: since=%d expires_after=%d; continue with: rush batch resume %s\n",
			h.Since, h.ExpiresAfter, identity.Root); err != nil {
			return err
		}
	}
	for _, node := range tree.Nodes {
		suffix := ""
		if node.Tolerated {
			suffix = toleratedSuffix
		}
		if _, err = fmt.Fprintf(cmd.OutOrStdout(), "%s%s %s %s%s\n", strings.Repeat("  ", node.Depth), node.NodeID, node.Kind, node.State, suffix); err != nil {
			return err
		}
	}
	for _, line := range batchShowQuestionLines(tree.Questions) {
		if _, err = fmt.Fprintf(cmd.OutOrStdout(), "%s\n", line); err != nil {
			return err
		}
	}
	return nil
}

type batchCLIAppContextKey struct{}

func batchAdd(cmd *cobra.Command, args []string) error {
	// The Add fragment wrapper is dropped by the parser (its items become the
	// fragment), so a root-level resumable declaration on the wrapper would
	// silently vanish. Refuse any wrapper declaration (true OR false) BEFORE
	// dropping it: decode and strict-parse ONCE (the walker already refuses
	// nested or malformed spellings) and then read the root declaration. The
	// parsed spec is reused below — the stdin reader is consumed.
	raw, err := decodeBatchSpecRaw(cmd)
	if err != nil {
		return err
	}
	spec, _, decl, err := parseBatchSpecRawParsed(raw)
	if err != nil {
		return err
	}
	if decl != resumableAbsent {
		return &batchQuestionsError{reason: "invalid_spec: invalid resumable placement"}
	}
	if spec.Batch != nil && spec.Batch.Inputs != "" { // An append reads the root's inputs.
		return &logic.Diagnostic{Code: "invalid_placement", Path: "inputs", Feature: "inputs"}
	}
	if spec.Batch != nil && spec.Batch.Env != "" { // And the root's env.
		return &logic.Diagnostic{Code: "invalid_placement", Path: "env", Feature: "env"}
	}
	if owner, ok := cmd.Context().Value(batchCLIAppContextKey{}).(*app.App); ok && owner != nil {
		if !owner.BatchOwnerRuntime() {
			return errors.New("batch add is owner-process-only; use 'rush batch stop' from another process")
		}
		if spec.Batch == nil {
			return errors.New("batch add spec must contain batch items")
		}
		// Resolve against the owner App's own store (the one BatchAdd re-reads),
		// never a store re-derived from flags or the working directory.
		fac, err := owner.BatchCLIStore()
		if err != nil {
			return err
		}
		identity, nodeID, err := findBatchCLIIdentity(cmd.Context(), fac.Store, args[0])
		if err != nil {
			return err
		}
		return mapBatchAddRouteRefusal(owner.BatchAdd(cmd.Context(), identity.Root, nodeID, spec.Batch.Items))
	}
	// A CLI invocation is a separate process and cannot possess the owner's runtime.
	store, _, _, _, closeStore, err := batchReadStore(cmd)
	if err == nil {
		defer closeStore()
		_, _, err = findBatchCLIIdentity(cmd.Context(), store, args[0])
		if err != nil {
			return err
		}
	}
	return errors.New("batch add is owner-process-only; use 'rush batch stop' for cross-process control")
}

// mapBatchAddRouteRefusal translates the owner-process add's typed add-route
// inheritance refusal into the command-scoped typed error: identity and scope
// denials exit 3, unavailable states exit 8. Any other error passes through.
func mapBatchAddRouteRefusal(err error) error {
	var refusal *resume.AddRouteRefusal
	if !errors.As(err, &refusal) {
		return err
	}
	switch refusal.Reason {
	case resume.AddRoutePrincipalMismatch, resume.AddRouteScopeMismatch:
		return &batchQuestionsError{reason: "denied: " + refusal.Reason, code: 3}
	default:
		return &batchQuestionsError{reason: "unavailable: " + refusal.Reason, code: batchQuestionsExitUnavailable}
	}
}

// batchQuestionsFixtureKey carries a test's result struct into the shared
// RunE implementations. Only the fixture command constructors below set it;
// the default NewBatchCmd tree never does.
type batchQuestionsFixtureKey struct{}

// batchQuestionsFixtureResult records the resolved durable-questions request
// for tests and may replace the App's capability port.
type batchQuestionsFixtureResult struct {
	DurableRequested bool
	Capabilities     appbatch.DurableBatchCapabilities
	RootID           string
	RefusalReason    string
}

// batchQuestionsFixtureFrom resolves the fixture's result struct from the
// command context; nil means no fixture context (the default tree).
func batchQuestionsFixtureFrom(cmd *cobra.Command) *batchQuestionsFixtureResult {
	fixture, ok := cmd.Context().Value(batchQuestionsFixtureKey{}).(*batchQuestionsFixtureResult)
	if !ok || fixture == nil {
		return nil
	}
	return fixture
}

// NewBatchRunCmdWithQuestions creates a test fixture command that reuses
// the production batchRun implementation.
func NewBatchRunCmdWithQuestions(result *batchQuestionsFixtureResult) *cobra.Command {
	cmd := &cobra.Command{
		Use: "run", Short: "Run a batch spec in this process and wait for it (fixture)",
		Args: cobra.NoArgs, SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if result != nil {
				cmd.SetContext(context.WithValue(cmd.Context(), batchQuestionsFixtureKey{}, result))
			}
			return batchRun(cmd, args)
		},
	}
	cmd.Flags().StringP("spec", "f", "-", "BatchSpec JSON or Ktav file (default stdin)")
	cmd.Flags().String("questions", "", "Questions profile; only the value durable is accepted")
	return cmd
}

func batchStop(cmd *cobra.Command, args []string) error {
	store, reader, readConn, writeConn, closeStore, err := batchReadStore(cmd)
	if err != nil {
		return err
	}
	defer closeStore()
	wait, _ := cmd.Flags().GetDuration("wait")
	if wait < 0 {
		return errors.New("--wait must be nonnegative")
	}
	if wait > 30*time.Second {
		return errors.New("--wait exceeds 30s limit")
	}
	identity, nodeID, err := findBatchCLIIdentity(cmd.Context(), store, args[0])
	if err != nil {
		return err
	}
	if remove, _ := cmd.Flags().GetBool("remove"); remove {
		if nodeID != identity.Root || wait != 0 {
			return errors.New("batch stop --remove takes a root id or root prefix and no --wait")
		}
		return batchRemove(cmd, store, identity, session.BatchSharedHostProbe(reader.DataDir))
	}
	if !jobbatch.State(identity.State).Terminal() {
		adoption, adoptionErr := resume.GetAdoption(cmd.Context(), readConn, identity.Root)
		if adoptionErr == nil && adoption.State == resume.AdoptionClaimed && adoption.ClaimHostID == portable.HandoffClaimHost {
			now := time.Now().Unix()
			request := portable.StopRequest{
				OwnerSessionID: identity.Owner, RootID: identity.Root, NodeID: nodeID,
				RequestID: uuid.NewString(), Now: now, Ownership: portable.StopOwnershipHandedOff,
			}
			if _, err := portable.StopAndProjectParkedRoot(cmd.Context(), writeConn, request); err != nil {
				return err
			}
			if j, _ := cmd.Flags().GetBool("json"); j {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]any{"state": "settled", "root_id": identity.Root, "node_id": nodeID})
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "stop settled: paused root %s was safely stopped\n", identity.Root)
			return err
		}
		if adoptionErr != nil && !errors.Is(adoptionErr, resume.ErrUnknownAdoption) {
			return adoptionErr
		}
	}
	target := session.BatchControlTarget{Owner: identity.Owner, Host: identity.Host, Root: identity.Root, Node: nodeID}
	req, err := store.BatchRequestStop(cmd.Context(), target, session.BatchSharedHostProbe(reader.DataDir))
	if errors.Is(err, session.ErrBatchControlHostDeadSettled) {
		if j, _ := cmd.Flags().GetBool("json"); j {
			return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]any{"state": "settled", "cause": "host_lost", "root_id": identity.Root, "node_id": nodeID})
		}
		_, err = fmt.Fprintf(cmd.OutOrStdout(), "stop settled: the host of root %s is dead, the root is now interrupted (host_lost)\n", identity.Root)
		return err
	}
	if err != nil {
		return err
	}
	state, answerCode := "queued", ""
	if wait > 0 {
		ctx, cancel := context.WithTimeout(cmd.Context(), wait)
		defer cancel()
		ack, pollErr := store.BatchCLIPollControl(ctx, target, req.RequestID, wait)
		if pollErr == nil && ack.AnswerCode != "" {
			if ack.AnswerCode != "accepted" {
				return fmt.Errorf("stop request was not accepted: %s", ack.AnswerCode)
			}
			state, answerCode = "applied", ack.AnswerCode
		} else if pollErr != nil && !errors.Is(pollErr, context.DeadlineExceeded) {
			return pollErr
		}
	}
	result := map[string]any{"request_id": req.RequestID, "state": state, "root_id": identity.Root, "node_id": nodeID}
	if answerCode != "" {
		result["answer_code"] = answerCode
	}
	if j, _ := cmd.Flags().GetBool("json"); j {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
	}
	_, err = fmt.Fprintf(cmd.OutOrStdout(), "stop %s: request %s\n", state, req.RequestID)
	return err
}

// NewBatchCmd returns the batch command tree, registering its flags and children
// exactly once. The package command is mutated only by this constructor.
var newBatchCmdOnce sync.Once

func NewBatchCmd() *cobra.Command {
	newBatchCmdOnce.Do(func() {
		batchRunCmd.Flags().StringP("spec", "f", "-", "BatchSpec JSON or Ktav file (default stdin)")
		batchRunCmd.Flags().String("session", "", "Owner session ID (created when omitted)")
		batchRunCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchRunCmd.Flags().Bool("detach", false, "Unsupported: detached execution is unavailable")
		batchRunCmd.Flags().String("questions", "", "Questions profile; only the value durable is accepted")
		batchAddCmd.Flags().StringP("spec", "f", "-", "Items JSON or Ktav file (default stdin)")
		batchStopCmd.Flags().Duration("wait", 0, "Wait up to 30s for owner acknowledgement; zero reports queued")
		batchShowCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchStopCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchStopCmd.Flags().Bool("remove", false, "Delete a finished batch from the store instead of stopping it")
		batchValidateCmd.Flags().StringP("spec", "f", "-", "BatchSpec JSON or Ktav file (default stdin)")
		batchValidateCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchCmd.AddCommand(batchRunCmd, batchShowCmd, batchAddCmd, batchStopCmd, batchValidateCmd,
			NewBatchAnswerCmd(), newBatchResumeCmd())
	})
	return cmdkit.DeepFreshCmd(batchCmd)
}

// batchResumeFixtureKey carries a test's capabilities and clock into the
// resume command. Only NewBatchResumeCmd sets it.
type batchResumeFixtureKey struct{}

// batchResumeFixtureResult carries the caller-supplied capability port and
// controllable clock for the fixture resume command. A nil Capabilities uses
// the App's own.
type batchResumeFixtureResult struct {
	Capabilities appbatch.DurableBatchCapabilities
	Clock        func() int64
}

func newBatchResumeCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:          "resume <root-id|prefix>",
		Short:        "Continue a paused durable batch in this process",
		Args:         cobra.ExactArgs(1),
		RunE:         batchResume,
		SilenceUsage: true,
		Long: `Continue a paused durable batch in this process: answered questions are
delivered to the original sub-agents and the batch runs on. A step whose
question passed its deadline ends as timed out and the batch runs on by its
ordinary rules. Run it from the workspace and data directory of the batch. A
process never resumes a root it paused itself.

Exit codes: 0 completed, 1 ended without completing or refused, 3 denied,
6 paused again (a question waits), 7 stale question, 8 resuming is
unavailable.`,
	}
	cmd.Flags().Bool("json", false, "Emit structured JSON")
	return cmd
}

// NewBatchResumeCmd composes the fixture `resume` command used ONLY by
// tests: the production command with the test's capabilities and clock
// carried in its context.
func NewBatchResumeCmd(result *batchResumeFixtureResult) *cobra.Command {
	cmd := newBatchResumeCmd()
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if result != nil {
			cmd.SetContext(context.WithValue(cmd.Context(), batchResumeFixtureKey{}, result))
		}
		return batchResume(cmd, args)
	}
	return cmd
}

// batchResumeResult is the JSON shape of one resume: finished renders the
// same root/owner/state/leaves object as batch run (questions omitted);
// paused adds the local question projection.
type batchResumeResult struct {
	RootID         string                   `json:"root_id"`
	OwnerSessionID string                   `json:"owner_session_id"`
	State          string                   `json:"state"`
	Leaves         []batchRunLeafResult     `json:"leaves"`
	Questions      []appbatch.LocalQuestion `json:"questions,omitempty"`
	UnusedAnswers  []string                 `json:"unused_answers,omitempty"`
}

// batchResumeError maps the typed appbatch resume refusal onto the command
// exit codes: an unavailable capability is 8, principal/scope denials are 3,
// a stale or consumed question is 7, any other refusal is 1. Non-refusal
// errors pass through unchanged.
func batchResumeError(err error) error {
	var refusal *appbatch.ResumeRefusal
	if !errors.As(err, &refusal) {
		return err
	}
	switch refusal.Reason {
	case appbatch.CapsReasonParkUnavailable, appbatch.CapsReasonRestoreUnavailable,
		appbatch.CapsReasonIdentityUnavailable, appbatch.CapsReasonScopeUnavailable,
		appbatch.CapsReasonStoreNotPersistent, appbatch.CapsReasonWritersIncompatible,
		appbatch.CapsReasonBindingsUnavailable:
		return &batchQuestionsError{reason: unavailableReason(refusal.Reason, refusal.Cause), code: batchQuestionsExitUnavailable}
	case appbatch.ResumeReasonPrincipalMismatch, appbatch.ResumeReasonScopeMismatch:
		return &batchQuestionsError{reason: "denied: " + refusal.Reason, code: 3}
	case appbatch.ResumeReasonStaleQuestion:
		return &batchQuestionsError{reason: "conflict: " + refusal.Reason, code: 7}
	default:
		return &batchQuestionsError{reason: "refused: " + refusal.Reason, code: 1}
	}
}

func batchResume(cmd *cobra.Command, args []string) error {
	profile, err := batchParkResumeProfile()
	if err != nil {
		return batchDurableError(cmd, err)
	}
	a, err := batchApp(cmd, false, app.WithBatchParkResume(profile))
	if err != nil {
		return err
	}
	defer a.Shutdown()
	if !a.BatchOwnerRuntime() {
		return errors.New("batch resume requires an owning runtime")
	}
	caps := a.BatchDurableCapabilities()
	var clock func() int64
	if fixture, ok := cmd.Context().Value(batchResumeFixtureKey{}).(*batchResumeFixtureResult); ok && fixture != nil {
		if fixture.Capabilities != nil {
			caps = fixture.Capabilities
		}
		clock = fixture.Clock
	}
	res, err := a.BatchResumeLocal(cmd.Context(), args[0], caps, clock)
	if err != nil {
		return batchResumeError(err)
	}
	if err := renderBatchResume(cmd, res); err != nil {
		return err
	}
	return batchResumeOutcomeError(res)
}

// renderBatchResume prints the resume result, including questions when paused.
func renderBatchResume(cmd *cobra.Command, res appbatch.LocalResumeResult) error {
	out := batchResumeResult{
		RootID:         res.Root,
		OwnerSessionID: res.Owner,
		State:          string(res.State),
		Leaves:         batchLeafResults(res.Nodes, res.Outputs, res.Statuses),
		Questions:      res.Questions,
		UnusedAnswers:  res.UnusedAnswers,
	}
	if j, _ := cmd.Flags().GetBool("json"); j {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(out)
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "batch %s %s\n", res.Root, res.State); err != nil {
		return err
	}
	for _, leaf := range out.Leaves {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s\n", batchLeafLine(leaf)); err != nil {
			return err
		}
	}
	for _, line := range batchShowQuestionLines(out.Questions) {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s\n", line); err != nil {
			return err
		}
	}
	for _, node := range out.UnusedAnswers {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(),
			"unused answer: node=%s was accepted but can no longer be delivered; it is kept\n", node); err != nil {
			return err
		}
	}
	for _, q := range out.Questions {
		if !q.Actionable {
			continue
		}
		if _, err := fmt.Fprintf(cmd.OutOrStdout(),
			"answer with: rush batch answer %s %s --token %s --sequence %s --route-revision %s --stdin\n",
			res.Root, q.NodeID, q.Token, q.Sequence, q.RouteRevision); err != nil {
			return err
		}
	}
	if res.Outcome == appbatch.LocalResumePaused {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "resume with: rush batch resume %s\n", res.Root); err != nil {
			return err
		}
	}
	return nil
}

// batchResumeOutcomeError maps the typed resume outcome onto the exit codes:
// paused is 6, a non-completed root is the incomplete error, and a completed
// root is success.
func batchResumeOutcomeError(res appbatch.LocalResumeResult) error {
	if res.Outcome == appbatch.LocalResumePaused {
		reason := "paused: batch " + res.Root + " awaits an answer"
		if res.Answered {
			reason = "paused: batch " + res.Root + " is answered and awaits resume"
		}
		return &batchQuestionsError{reason: reason, code: 6}
	}
	if res.State != jobbatch.StateCompleted {
		return app.NewRunIncompleteError("batch", fmt.Sprintf("root state %s", res.State))
	}
	return nil
}
