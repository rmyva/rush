package queuecmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/queue"
	verifyrows "github.com/PHPCraftdream/rush/internal/serve/cmd/run/verifyrows"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/spf13/cobra"
)

var (
	batchCmd = &cobra.Command{
		Use:   "batch",
		Short: "Run and inspect durable job batches",
		Long: `Run a durable job batch from a spec and inspect or stop it by root id.

Commands: run (execute a spec file or stdin and wait), show (node tree for
a batch root), add (owner-process-only item addition), stop (queue a stop
request), validate (offline structural check, no authority attestation).
Served, answerable batches go through "rush api batch run".`,
		Example: `rush batch run < spec.json
rush batch show <root-id>
rush batch validate -f spec.json`,
	}
	batchRunCmd = &cobra.Command{
		Use: "run", Short: "Run a batch spec in this process and wait for it", Args: cobra.NoArgs, RunE: batchRun, Long: `Run a batch spec (JSON or Ktav, from a file or standard input) in this
process. A .ktav file is parsed as Ktav; standard input is parsed as JSON
when it is a JSON document, otherwise as Ktav.

The batch runs standalone and unattended: the owner session has no
answering surface, so agent leaves are submitted WITHOUT a held-question
answer route. ask_question is not advertised to them and any stale or
forged ask call is rejected without a hold or a notice. If tasks need an
answerable question route, use the served intake (rush api batch run / POST
/batches) and answer with rush api batch answer.

This command waits for the batch. There is no detached execution; --detach
is unsupported.

Every task leaf reports an output_status: available (output was read,
including a successful read of zero bytes), not_started (the leaf never
ran, e.g. a sequential stop skip), or expired (a released leaf whose
cached output is gone). --json always includes output_status; text lines
append " output_status=<value>" only for not_started and expired.

Task leaves may declare P1 logic: an author id, a nonempty needs array of
sibling ids, and an if predicate string (for example failure() or
needs.guide.result == 'failed'). A leaf with needs waits until every
named sibling is terminal and runs only when its predicate holds; an
unmet predicate skips the leaf. JSON "if":false is not an expression and
is rejected; use rush batch validate -f to check structure offline.`,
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
(--json: state "settled").`}
)

func batchApp(cmd *cobra.Command, owner bool) (*app.App, error) {
	a, err := cmdkit.SetupApp(cmd)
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
		results = append(results, batchRunLeafResult{NodeID: node.NodeID, State: node.State, Code: node.OutcomeCode, Summary: node.OutcomeSummary, Output: outputByNode[node.NodeID], OutputStatus: statusByNode[node.NodeID], Details: details})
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
	// Fixture-only questions-profile resolution: refusals happen BEFORE any
	// App or store is opened; a durable request is recorded ONLY in the
	// fixture's result struct (absent without the fixture context) and never
	// changes submission, routing or execution. The default tree registers no
	// --questions flag, so resolveBatchQuestionsProfile is a no-op there.
	durable, err := resolveBatchQuestionsProfile(cmd, decl)
	if err != nil {
		return err
	}
	if durable {
		if fixture, ok := cmd.Context().Value(batchQuestionsFixtureKey{}).(*batchQuestionsFixtureResult); ok && fixture != nil {
			fixture.DurableRequested = true
		}
	}
	a, err := batchApp(cmd, false)
	if err != nil {
		return err
	}
	defer a.Shutdown()
	if !a.BatchOwnerRuntime() {
		return errors.New("batch run requires an owning runtime; detached execution is unavailable")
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
		// Fixture-only durable request: the OS-identity principal and the
		// data-dir scope key are derived inside BatchSubmitDurable (never
		// --session); a refusal happens there before any reservation or
		// provider call, so no root id is printed.
		if fixture := batchQuestionsFixtureFrom(cmd); fixture != nil {
			durableRoot, err := a.BatchSubmitDurable(ctx, sess.ID, spec, fixture.Capabilities)
			if err != nil {
				var refusal *appbatch.CapabilityRefusal
				if errors.As(err, &refusal) {
					fixture.RefusalReason = refusal.Reason
					return &batchQuestionsError{reason: "unavailable: " + refusal.Reason, code: batchQuestionsExitUnavailable}
				}
				return err
			}
			root = durableRoot
			fixture.RootID = durableRoot
		}
	}
	if root == "" {
		root, err = a.BatchSubmitRefUnattended(ctx, sess.ID, spec)
		if err != nil {
			return err
		}
	}
	stored, waitErr := a.BatchWait(cmd.Context(), sess.ID, root)
	if waitErr != nil {
		return waitErr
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

// batchLeafLine renders one text leaf line. Available leaves keep the exact
// legacy shape; only not_started and expired append ` output_status=<value>`
// (their output is always empty).
func batchLeafLine(leaf batchRunLeafResult) string {
	line := fmt.Sprintf("%s %s code=%s summary=%s output=%s", leaf.NodeID, leaf.State, leaf.Code, leaf.Summary, leaf.Output)
	if leaf.OutputStatus == appbatch.BatchOutputNotStarted || leaf.OutputStatus == appbatch.BatchOutputExpired {
		line += fmt.Sprintf(" output_status=%s", leaf.OutputStatus)
	}
	return line
}

func batchReadStore(cmd *cobra.Command) (*session.BatchStore, *session.BatchLiveReader, *sql.DB, func(), error) {
	cwd, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	dataDirFlag, _ := cmd.Flags().GetString("data-dir")
	dataDir, err := config.ResolveDataDirectory(cwd, dataDirFlag)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	conn, err := db.Connect(cmd.Context(), dataDir)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	read, err := db.ConnectRead(cmd.Context(), dataDir)
	if err != nil {
		_ = db.ReleaseConn(conn)
		return nil, nil, nil, nil, err
	}
	closeStore := func() { _ = db.ReleaseConn(read); _ = db.ReleaseConn(conn) }
	return session.NewBatchStore(conn), session.NewBatchLiveReader(db.New(read), dataDir), read, closeStore, nil
}

type (
	batchShowNode struct {
		NodeID   string `json:"node_id"`
		ParentID string `json:"parent_id"`
		Depth    int    `json:"depth"`
		Kind     string `json:"kind"`
		State    string `json:"state"`
	}
	batchShowTree struct {
		RootID         string          `json:"root_id"`
		OwnerSessionID string          `json:"owner_session_id"`
		HostID         string          `json:"host_id"`
		Incarnation    string          `json:"incarnation"`
		Complete       bool            `json:"complete"`
		Nodes          []batchShowNode `json:"nodes"`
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
		tree.Nodes = append(tree.Nodes, batchShowNode{NodeID: node.NodeID, ParentID: node.ParentID, Depth: node.Depth, Kind: node.Kind, State: node.State})
	}
	return tree, nil
}

// batchCLIQuestionScope builds the local question reader identity from THE
// local operator principal (appbatch.LocalOperatorPrincipal: kind human, id
// = deterministic hash of the OS user's id). It NEVER reads an identity from
// a ref, --session or row data. The principal grants nothing by itself: the
// reader lists a question only when its persisted route reached or currently
// assigns exactly this principal, so roots without such questions keep
// today's exact bytes.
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
	store, reader, readConn, closeStore, err := batchReadStore(cmd)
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
	for _, node := range tree.Nodes {
		if _, err = fmt.Fprintf(cmd.OutOrStdout(), "%s%s %s %s\n", strings.Repeat("  ", node.Depth), node.NodeID, node.Kind, node.State); err != nil {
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
	store, _, _, closeStore, err := batchReadStore(cmd)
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

// batchQuestionsFixtureKey carries the fixture's result struct into the
// shared RunE implementations. Only the fixture command constructors below
// set it; the default NewBatchCmd tree never does.
type batchQuestionsFixtureKey struct{}

// batchQuestionsFixtureResult records the resolved durable-questions request
// for tests. Nothing in production writes or reads it.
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

// NewBatchRunCmdWithQuestions composes the fixture `run` command used ONLY
// by tests: a fresh command that reuses the production batchRun with the
// fixture-only --questions flag registered. The DEFAULT NewBatchCmd tree is
// untouched: batchRun reads the flag by lookup, and commands without it
// resolve nothing.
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
	store, reader, _, closeStore, err := batchReadStore(cmd)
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

// NewBatchCmd returns the rush batchCmd command tree, registering its flags and children
// exactly once (former package init body; lane K2 of the sprint0 cmd split
// removed package init registration). The command object itself is a package
// var that only this constructor mutates.
var newBatchCmdOnce sync.Once

func NewBatchCmd() *cobra.Command {
	newBatchCmdOnce.Do(func() {
		batchRunCmd.Flags().StringP("spec", "f", "-", "BatchSpec JSON or Ktav file (default stdin)")
		batchRunCmd.Flags().String("session", "", "Owner session ID (created when omitted)")
		batchRunCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchRunCmd.Flags().Bool("detach", false, "Unsupported: detached execution is unavailable")
		batchAddCmd.Flags().StringP("spec", "f", "-", "Items JSON or Ktav file (default stdin)")
		batchStopCmd.Flags().Duration("wait", 0, "Wait up to 30s for owner acknowledgement; zero reports queued")
		batchShowCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchStopCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchValidateCmd.Flags().StringP("spec", "f", "-", "BatchSpec JSON or Ktav file (default stdin)")
		batchValidateCmd.Flags().Bool("json", false, "Emit structured JSON")
		batchCmd.AddCommand(batchRunCmd, batchShowCmd, batchAddCmd, batchStopCmd, batchValidateCmd)
	})
	return cmdkit.DeepFreshCmd(batchCmd)
}

// roleOrDefault maps an empty task role to the runner default. Moved from
// queue.go (pure move) to keep that file under its 880-line cap.
func roleOrDefault(role string) string {
	if role == "" {
		return "smart"
	}
	return role
}

// appendWorktreeTaskArgs appends the stored worktree flags (--worktree,
// --fetch, --base, --branch) to the spawned rush run argv (fork patch
// (worktree-fetch)). --fetch is emitted only when the row carries it and only
// after --worktree. Lives next to appendVerifyTaskArgs instead of queue.go to
// keep that file under its 880-line cap.
func appendWorktreeTaskArgs(args []string, t queue.Task) []string {
	if t.Worktree != "" {
		args = append(args, "--worktree", t.Worktree)
		if t.WorktreeFetch {
			args = append(args, "--fetch")
		}
	}
	if t.WorktreeBase != "" {
		args = append(args, "--base", t.WorktreeBase)
	}
	if t.WorktreeBranch != "" {
		args = append(args, "--branch", t.WorktreeBranch)
	}
	return args
}

// appendVerifyTaskArgs appends the `rush run --verify*` flags stored on a
// queue task to the spawned rush run argv, verbatim (fork patch (verify)).
// Mirrors the append style of --max-cost/--max-tokens/--timeout in
// runQueueTaskOutcome: entries are added only when the row actually carries
// them, and an explicit --verify-rounds 0 survives the round trip (it is
// stored as a non-NULL 0). Lives here instead of queue.go to keep that file
// under its 880-line cap.
func appendVerifyTaskArgs(args []string, t queue.Task) []string {
	if t.VerifyCommand == "" && t.VerifyCommands == "" && t.VerifyRows == "" && t.VerifyWrap == "" {
		return args
	}
	if t.VerifyCommand != "" {
		args = append(args, "--verify", t.VerifyCommand)
	}
	if t.VerifyRounds.Valid {
		args = append(args, "--verify-rounds", strconv.FormatInt(t.VerifyRounds.Int64, 10))
	}
	if t.VerifyLock != "" {
		args = append(args, "--verify-lock", t.VerifyLock)
	}
	for _, pair := range t.VerifyEnvPairs() {
		if pair != "" {
			args = append(args, "--verify-env", pair)
		}
	}
	if t.VerifyTimeout != "" {
		args = append(args, "--verify-timeout", t.VerifyTimeout)
	}
	for _, c := range t.VerifyCommandList() {
		if c != "" {
			args = append(args, "--verify", c)
		}
	}
	for _, spec := range t.VerifyRowSpecs() {
		if spec != "" {
			args = append(args, "--verify-row", spec)
		}
	}
	if t.VerifyWrap != "" {
		args = append(args, "--verify-wrap", t.VerifyWrap)
	}
	return args
}

// readQueueAddVerifyFlags reads and validates the verify flags of
// `rush queue add` before any stdin read, using the same parser as
// `rush run --verify`.
func readQueueAddVerifyFlags(cmd *cobra.Command) (queueVerifyFlags, error) {
	f := queueVerifyFlags{}
	f.commands, _ = cmd.Flags().GetStringArray("verify")
	f.rows, _ = cmd.Flags().GetStringArray("verify-row")
	f.wrap, _ = cmd.Flags().GetString("verify-wrap")
	f.rounds, _ = cmd.Flags().GetInt("verify-rounds")
	f.lock, _ = cmd.Flags().GetString("verify-lock")
	f.env, _ = cmd.Flags().GetStringArray("verify-env")
	f.timeout, _ = cmd.Flags().GetDuration("verify-timeout")
	timeout := ""
	if f.timeout > 0 {
		timeout = f.timeout.String()
	}
	if _, err := verifyrows.Resolve(verifyrows.Values{
		Commands: f.commands, RowSpecs: f.rows, Wrap: f.wrap,
		Rounds: f.rounds, RoundsName: "--verify-rounds",
		Lock: f.lock, Env: f.env, Timeout: timeout,
	}); err != nil {
		return queueVerifyFlags{}, err
	}
	return f, nil
}

// applyQueueAddVerifyFlags stores the verified flags on the task row (first
// --verify keeps the legacy verify_command column; extras are JSON arrays).
func applyQueueAddVerifyFlags(cmd *cobra.Command, task *queue.Task, f queueVerifyFlags) {
	if len(f.commands) == 0 && len(f.rows) == 0 {
		return
	}
	if len(f.commands) > 0 {
		task.VerifyCommand = f.commands[0]
		if len(f.commands) > 1 {
			task.VerifyCommands = queue.EncodeVerifyList(f.commands[1:])
		}
	}
	if len(f.rows) > 0 {
		task.VerifyRows = queue.EncodeVerifyList(f.rows)
	}
	task.VerifyWrap = f.wrap
	if cmd.Flags().Changed("verify-rounds") || f.rounds != 3 {
		task.VerifyRounds = sql.NullInt64{Int64: int64(f.rounds), Valid: true}
	}
	if cmd.Flags().Changed("verify-lock") || (f.lock != "verify" && f.lock != "") {
		task.VerifyLock = f.lock
	}
	task.VerifyEnv = strings.Join(f.env, "\n")
	if f.timeout > 0 {
		task.VerifyTimeout = f.timeout.String()
	}
}

// ---- LOCAL-Q-D: dormant `batch resume ROOT` (fixture composition only;
// never registered in the default tree). -------------------------------

// batchResumeFixtureKey carries the fixture's capabilities and clock into
// the resume command. Only NewBatchResumeCmd sets it; the default tree never
// does.
type batchResumeFixtureKey struct{}

// batchResumeFixtureResult carries the caller-supplied capability port and
// controllable clock for the fixture resume command. A nil Capabilities
// uses appbatch.ProductionDurableCapabilities (park_unavailable).
type batchResumeFixtureResult struct {
	Capabilities appbatch.DurableBatchCapabilities
	Clock        func() int64
}

// NewBatchResumeCmd composes the fixture `resume` command used ONLY by
// tests: a fresh command that reuses the production batchResume with the
// fixture capabilities and clock carried in its context. The DEFAULT
// NewBatchCmd tree is untouched.
func NewBatchResumeCmd(result *batchResumeFixtureResult) *cobra.Command {
	cmd := &cobra.Command{
		Use:          "resume <root-id|prefix>",
		Short:        "Resume a handed-off durable local batch root",
		Args:         cobra.ExactArgs(1),
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if result != nil {
				cmd.SetContext(context.WithValue(cmd.Context(), batchResumeFixtureKey{}, result))
			}
			return batchResume(cmd, args)
		},
	}
	cmd.Flags().Bool("json", false, "Emit structured JSON")
	return cmd
}

// batchResumeResult is the JSON shape of one resume: finished renders the
// same root/owner/state/leaves object as batch run (questions omitted);
// paused/expired adds the local question projection.
type batchResumeResult struct {
	RootID         string                   `json:"root_id"`
	OwnerSessionID string                   `json:"owner_session_id"`
	State          string                   `json:"state"`
	Leaves         []batchRunLeafResult     `json:"leaves"`
	Questions      []appbatch.LocalQuestion `json:"questions,omitempty"`
}

// batchResumeError maps the typed appbatch resume refusal onto the command
// exit codes: park/restore unavailable is 8, principal/scope denials are 3,
// a stale or consumed question is 7, any other refusal is 1. Non-refusal
// errors pass through unchanged.
func batchResumeError(err error) error {
	var refusal *appbatch.ResumeRefusal
	if !errors.As(err, &refusal) {
		return err
	}
	switch refusal.Reason {
	case appbatch.CapsReasonParkUnavailable, appbatch.CapsReasonRestoreUnavailable:
		return &batchQuestionsError{reason: "unavailable: " + refusal.Reason, code: batchQuestionsExitUnavailable}
	case appbatch.ResumeReasonPrincipalMismatch, appbatch.ResumeReasonScopeMismatch:
		return &batchQuestionsError{reason: "denied: " + refusal.Reason, code: 3}
	case appbatch.ResumeReasonStaleQuestion:
		return &batchQuestionsError{reason: "conflict: " + refusal.Reason, code: 7}
	default:
		return &batchQuestionsError{reason: "refused: " + refusal.Reason, code: 1}
	}
}

func batchResume(cmd *cobra.Command, args []string) error {
	a, err := batchApp(cmd, false)
	if err != nil {
		return err
	}
	defer a.Shutdown()
	if !a.BatchOwnerRuntime() {
		return errors.New("batch resume requires an owning runtime")
	}
	caps := appbatch.ProductionDurableCapabilities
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

// renderBatchResume prints the resume result: finished renders the batch
// run lines (root/state + leaf lines); paused/expired also prints the local
// question projection and the answer hint for each actionable question.
func renderBatchResume(cmd *cobra.Command, res appbatch.LocalResumeResult) error {
	out := batchResumeResult{
		RootID:         res.Root,
		OwnerSessionID: res.Owner,
		State:          string(res.State),
		Leaves:         batchLeafResults(res.Nodes, res.Outputs, res.Statuses),
		Questions:      res.Questions,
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
	return nil
}

// batchResumeOutcomeError maps the typed resume outcome onto the exit codes:
// paused is 6, an expired or non-completed root is the incomplete error, and
// a completed root is success.
func batchResumeOutcomeError(res appbatch.LocalResumeResult) error {
	switch res.Outcome {
	case appbatch.LocalResumePaused:
		return &batchQuestionsError{reason: "paused: batch " + res.Root + " awaits an answer", code: 6}
	case appbatch.LocalResumeExpired:
		return app.NewRunIncompleteError("batch", fmt.Sprintf("root state %s", res.State))
	}
	if res.State != jobbatch.StateCompleted {
		return app.NewRunIncompleteError("batch", fmt.Sprintf("root state %s", res.State))
	}
	return nil
}
