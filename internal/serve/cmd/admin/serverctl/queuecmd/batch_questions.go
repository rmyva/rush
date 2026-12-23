package queuecmd

// batch_questions.go holds the OFFLINE, store-only `batch answer` command.
// It saves exactly one answer from a second process and executes
// nothing: it never drives or claims a model, never starts a provider, and
// makes no delivery claim. Owner, child and marker depth are read from
// persisted state (batch_nodes root row, batch_questions row, the persisted
// canonical question marker's depth field) — never from a flag or a
// "newest hold" guess. The actor is THE local operator principal
// (appbatch.LocalOperatorPrincipal), which grants nothing by itself: the
// store accepts only when the question's persisted route currently assigns
// exactly that principal.
//
// It also holds what a person does about a durable batch nobody finished:
// `batch show` names a handed-off root nobody has taken, and
// `batch stop --remove` deletes a finished one.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/batch/sessionbatch"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/session/state/sessionnotice"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
)

// batchAnswerError is THE single typed refusal type of the offline answer
// command. Exit codes (never 0/1/6/70, which keep their existing meanings):
// 2 malformed input (bad ref, missing --stdin, blank/invalid-UTF-8/oversize
// answer), 3 denied (the local operator is not the current assignee),
// 4 foreign or unknown question (no existence disclosure), 7 stale or
// conflict (stale sequence/token/route revision; different bytes after a
// first answer), 8 unavailable (marker depth not derivable from persisted
// state, or a store error).
type batchAnswerError struct {
	code   int
	reason string
	err    error
}

func (e *batchAnswerError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("batch answer: %s", e.reason)
	}
	return fmt.Sprintf("batch answer: %s: %s", e.reason, e.err)
}

func (e *batchAnswerError) Unwrap() error { return e.err }

// ExitCode is honored by the production exit classifier (out.TokensExitCode).
func (e *batchAnswerError) ExitCode() int { return e.code }

func batchAnswerFail(code int, reason string, err error) error {
	return &batchAnswerError{code: code, reason: reason, err: err}
}

// batchLocalPrincipalChecked is the test seam for the local operator
// identity lookup; production always uses appbatch.LocalOperatorPrincipalChecked.
var batchLocalPrincipalChecked = appbatch.LocalOperatorPrincipalChecked

func flagValue(cmd *cobra.Command, name string) string { v, _ := cmd.Flags().GetString(name); return v }

func batchAnswerDataDir(cmd *cobra.Command) (string, error) {
	cwd, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return "", err
	}
	dataDirFlag, _ := cmd.Flags().GetString("data-dir")
	return config.ResolveDataDirectory(cwd, dataDirFlag)
}

// NewBatchAnswerCmd returns a fresh batch answer command.
func NewBatchAnswerCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "answer <root-id> <node-id>",
		Short: "Store one answer to a question of a durable batch",
		Args:  cobra.ExactArgs(2),
		RunE:  batchAnswer,
		Long: `Store one exact answer to a question of a durable batch. The answer is read
from standard input and nothing runs until rush batch resume <root-id>. Copy
--token, --sequence and --route-revision from the paused command's output or
from rush batch show. Only the local operator the question was routed to may
answer.

Exit codes: 2 malformed input, 3 denied, 4 unknown question, 7 stale or
conflicting, 8 unavailable.`,
		Example: `rush batch answer <root-id> <node-id> --token 1 --sequence 1 --route-revision 2 --stdin < answer.txt`,
	}
	cmd.Flags().String("token", "", "Publishing logical token of the question (exact)")
	cmd.Flags().String("sequence", "", "Question sequence (exact, positive)")
	cmd.Flags().String("route-revision", "", "Observed route revision (fence)")
	cmd.Flags().Bool("stdin", false, "Read the answer bytes from standard input (required)")
	cmd.Flags().Bool("json", false, "Emit structured JSON")
	return cmd
}

type batchAnswerReceipt struct {
	RootID           string `json:"root_id"`
	NodeID           string `json:"node_id"`
	Token            string `json:"token"`
	Sequence         string `json:"sequence"`
	Accepted         bool   `json:"accepted"`
	AcceptedAt       int64  `json:"accepted_at"`
	AcceptedRevision int64  `json:"accepted_revision"`
	Replayed         bool   `json:"replayed"`
}

func batchAnswer(cmd *cobra.Command, args []string) error {
	if stdin, _ := cmd.Flags().GetBool("stdin"); !stdin {
		// Never read stdin implicitly.
		return batchAnswerFail(2, "malformed_input", errors.New("--stdin is required"))
	}
	// The actor principal is derived FIRST, before any input parsing, the
	// database is opened or any store is touched: without an authenticated
	// local operator identity the command refuses without creating a
	// database file or writing a row.
	principal, err := batchLocalPrincipalChecked()
	if err != nil {
		return batchAnswerFail(8, "unavailable", err)
	}
	rootID, nodeID := args[0], args[1]
	token, err := resume.ParsePositiveDecimal(flagValue(cmd, "token"))
	if err != nil {
		return batchAnswerFail(2, "malformed_input", fmt.Errorf("token: %w", err))
	}
	sequence, err := resume.ParsePositiveDecimal(flagValue(cmd, "sequence"))
	if err != nil {
		return batchAnswerFail(2, "malformed_input", fmt.Errorf("sequence: %w", err))
	}
	revision, err := resume.ParsePositiveDecimal(flagValue(cmd, "route-revision"))
	if err != nil {
		return batchAnswerFail(2, "malformed_input", fmt.Errorf("route-revision: %w", err))
	}
	// Read at most limit+1 bytes so oversize is detected before any store
	// call; valid bytes (including a final newline) are preserved untouched.
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, resume.MaxAnswerBytes+1))
	if err != nil {
		return batchAnswerFail(2, "malformed_input", err)
	}
	text := string(raw)
	if err := resume.ValidateAnswerText(text); err != nil {
		return batchAnswerFail(2, "malformed_input", err)
	}
	// The actor principal is derived BEFORE the database is opened or any
	// store write happens (the early check above); see batchLocalPrincipalChecked.
	ref := resume.QuestionRef{RootID: rootID, NodeID: nodeID, Token: token, Sequence: sequence}

	dir, err := batchAnswerDataDir(cmd)
	if err != nil {
		return batchAnswerFail(8, "unavailable", err)
	}
	conn, err := db.Connect(cmd.Context(), dir)
	if err != nil {
		return batchAnswerFail(8, "unavailable", err)
	}
	defer func() { _ = db.ReleaseConn(conn) }()
	store, _, closeTrees := batchStores(cmd.Context(), dir, conn, conn)
	defer closeTrees()
	rows, release, err := store.RootWriter(cmd.Context(), rootID, conn)
	if err != nil {
		return batchAnswerFail(8, "unavailable", err)
	}
	defer release()

	owner, err := batchAnswerRootOwner(cmd.Context(), rows, rootID)
	if err != nil {
		return err
	}
	child, err := batchAnswerChildSession(cmd.Context(), rows, ref)
	if err != nil {
		return err
	}
	depth, err := batchAnswerMarkerDepth(cmd.Context(), rows, owner, ref, child)
	if err != nil {
		return err
	}
	receipt, err := store.BatchAcceptChildAnswerExact(cmd.Context(), owner, sessionbatch.BatchAcceptAnswerInput{
		Ref: ref, ChildSessionID: child, ActorSessionID: principal.ID, ActorKind: principal.Kind,
		Text: text, RouteRevision: revision, Depth: depth, AcceptedAt: time.Now().Unix(),
	})
	if err != nil {
		return classifyBatchAnswerError(err)
	}
	out := batchAnswerReceipt{
		RootID: ref.RootID, NodeID: ref.NodeID,
		Token: flagValue(cmd, "token"), Sequence: flagValue(cmd, "sequence"),
		Accepted: true, AcceptedAt: receipt.AcceptedAt, AcceptedRevision: receipt.AcceptedRevision, Replayed: receipt.Replayed,
	}
	if j, _ := cmd.Flags().GetBool("json"); j {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(out)
	}
	_, err = fmt.Fprintf(cmd.OutOrStdout(), "accepted node=%s sequence=%s token=%s accepted_at=%d accepted_revision=%d replayed=%t\n",
		out.NodeID, out.Sequence, out.Token, out.AcceptedAt, out.AcceptedRevision, out.Replayed)
	return err
}

// classifyBatchAnswerError maps store outcomes onto the typed refusal codes.
func classifyBatchAnswerError(err error) error {
	switch {
	case errors.Is(err, resume.ErrUnknownQuestion):
		return batchAnswerFail(4, "unknown_question", err)
	case errors.Is(err, resume.ErrNotOriginalActor),
		errors.Is(err, resume.ErrRouteNotReached),
		errors.Is(err, resume.ErrRouteUnauthorized):
		return batchAnswerFail(3, "denied", err)
	case errors.Is(err, resume.ErrValidation):
		return batchAnswerFail(2, "malformed_input", err)
	case errors.Is(err, resume.ErrRouteStale),
		errors.Is(err, resume.ErrConflict),
		errors.Is(err, resume.ErrNotWaiting),
		errors.Is(err, sessionbatch.ErrBatchChildAnswerStaleQuestion):
		return batchAnswerFail(7, "conflict", err)
	default:
		return batchAnswerFail(8, "unavailable", err)
	}
}

// batchAnswerRootOwner resolves the exact root row's owner session. A
// missing root is a foreign/unknown refusal without disclosure of anything
// else.
func batchAnswerRootOwner(ctx context.Context, conn *sql.DB, rootID string) (string, error) {
	var owner string
	err := conn.QueryRowContext(ctx,
		`SELECT owner_session_id FROM batch_nodes WHERE node_id = ? AND root_id = ?`, rootID, rootID).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return "", batchAnswerFail(4, "unknown_question", errors.New("unknown batch root"))
	}
	if err != nil {
		return "", batchAnswerFail(8, "unavailable", err)
	}
	return owner, nil
}

func batchAnswerChildSession(ctx context.Context, conn *sql.DB, ref resume.QuestionRef) (string, error) {
	question, err := db.New(conn).GetBatchQuestion(ctx, db.GetBatchQuestionParams{
		RootID: ref.RootID, NodeID: ref.NodeID, LogicalToken: ref.Token, QuestionSeq: ref.Sequence,
	})
	if errors.Is(err, sql.ErrNoRows) {
		// Same typed stale-vs-unknown split the store applies: another
		// sequence/token of this node's question is stale (7), anything
		// else is unknown (4) without disclosing existence.
		var one int
		serr := conn.QueryRowContext(ctx,
			`SELECT 1 FROM batch_questions WHERE root_id=? AND node_id=? LIMIT 1`,
			ref.RootID, ref.NodeID).Scan(&one)
		if serr == nil {
			return "", batchAnswerFail(7, "conflict", sessionbatch.ErrBatchChildAnswerStaleQuestion)
		}
		return "", batchAnswerFail(4, "unknown_question", resume.ErrUnknownQuestion)
	}
	if err != nil {
		return "", batchAnswerFail(8, "unavailable", err)
	}
	return question.ChildSessionID, nil
}

// batchAnswerMarkerDepth derives the marker depth from the PERSISTED
// canonical question marker in session_notices (never a flag, never a
// "newest hold" guess). No persisted marker, an unparseable depth, or
// inconsistent depths across rows are a typed refusal: unavailable.
func batchAnswerMarkerDepth(ctx context.Context, conn *sql.DB, owner string, ref resume.QuestionRef, child string) (int64, error) {
	prefix := fmt.Sprintf("[batch-question node=%s token=%d sequence=%d ", ref.NodeID, ref.Token, ref.Sequence)
	rows, err := conn.QueryContext(ctx,
		`SELECT text FROM session_notices WHERE kind = ? AND owner = ? AND substr(text, 1, ?) = ?`,
		sessionnotice.NoticeKindChildQuestion, owner, len(prefix), prefix)
	if err != nil {
		return 0, batchAnswerFail(8, "unavailable", err)
	}
	defer rows.Close()
	depth := int64(0)
	matches := 0
	for rows.Next() {
		var text string
		if err := rows.Scan(&text); err != nil {
			return 0, batchAnswerFail(8, "unavailable", err)
		}
		header, _, _ := strings.Cut(text, "]\n")
		var rowDepth int64
		var rowChild string
		sawDepth := false
		for _, field := range strings.Fields(strings.TrimPrefix(header, "[batch-question ")) {
			if value, ok := strings.CutPrefix(field, "depth="); ok {
				sawDepth = true
				rowDepth, _ = resume.ParsePositiveDecimal(value)
			}
			if value, ok := strings.CutPrefix(field, "child="); ok {
				rowChild = value
			}
		}
		if !sawDepth || rowDepth <= 0 || rowChild != child {
			return 0, batchAnswerFail(8, "unavailable", errors.New("question marker depth not derivable from persisted state"))
		}
		if matches > 0 && rowDepth != depth {
			return 0, batchAnswerFail(8, "unavailable", errors.New("question marker depth not derivable from persisted state"))
		}
		depth = rowDepth
		matches++
	}
	if err := rows.Err(); err != nil {
		return 0, batchAnswerFail(8, "unavailable", err)
	}
	if matches == 0 {
		return 0, batchAnswerFail(8, "unavailable", errors.New("no persisted question marker"))
	}
	return depth, nil
}

// batchShowHandoff is an unclaimed handoff, in Unix seconds. Maintenance may
// expire the root once ExpiresAfter has passed.
type batchShowHandoff struct {
	Since        int64 `json:"since"`
	ExpiresAfter int64 `json:"expires_after"`
}

// batchShowHandoffOf is nil unless the unfinished root is handed off and
// nobody has taken it: its nodes still read as running.
func batchShowHandoffOf(ctx context.Context, conn *sql.DB, identity session.BatchCLIIdentity) (*batchShowHandoff, error) {
	if jobbatch.State(identity.State).Terminal() {
		return nil, nil
	}
	adoption, err := resume.GetAdoption(ctx, conn, identity.Root)
	if errors.Is(err, resume.ErrUnknownAdoption) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("batch show: handoff of %s: %w", identity.Root, err)
	}
	if adoption.State != resume.AdoptionClaimed || adoption.ClaimHostID != resume.PortableOwner {
		return nil, nil
	}
	return &batchShowHandoff{
		Since:        adoption.UpdatedAt,
		ExpiresAfter: adoption.UpdatedAt + int64(session.AsyncDataRetentionAge/time.Second),
	}, nil
}

type batchRemoveResult struct {
	State          string   `json:"state"`
	RootID         string   `json:"root_id"`
	RootState      string   `json:"root_state"`
	OwnerSessionID string   `json:"owner_session_id"`
	Nodes          int64    `json:"nodes"`
	Questions      int64    `json:"questions"`
	UnusedAnswers  []string `json:"unused_answers,omitempty"`
}

func batchRemove(cmd *cobra.Command, store *session.BatchStore, identity session.BatchCLIIdentity, probe session.BatchHostProbe) error {
	removed, err := store.BatchRemoveFinishedRoot(cmd.Context(), identity.Owner, identity.Root, probe)
	if err != nil {
		return err
	}
	result := batchRemoveResult{
		State: "removed", RootID: identity.Root, RootState: removed.State, OwnerSessionID: identity.Owner,
		Nodes: removed.Nodes, Questions: removed.Questions, UnusedAnswers: removed.UnusedAnswers,
	}
	if j, _ := cmd.Flags().GetBool("json"); j {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "removed batch %s (%s): %d nodes, %d questions, %d unused answers; session %s is kept\n",
		result.RootID, result.RootState, result.Nodes, result.Questions, len(result.UnusedAnswers), result.OwnerSessionID); err != nil {
		return err
	}
	for _, node := range result.UnusedAnswers {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "removed unused answer: node=%s\n", node); err != nil {
			return err
		}
	}
	return nil
}

// batchStores are the store and live reader of an offline command; both reach
// sessions that live in their tree database.
func batchStores(ctx context.Context, dataDir string, write, read *sql.DB) (*session.BatchStore, *session.BatchLiveReader, func()) {
	// No layout: this opens an existing registry and takes no new roots.
	tree := treestore.OpenForLayout(ctx, dataDir, "")
	trees := routed.Trees{Store: tree}
	reader := session.RouteBatchLiveReader(session.NewBatchLiveReader(db.New(read), dataDir), trees)
	return session.NewBatchStore(write).Routed(trees), reader, func() {
		if err := tree.Close(); err != nil {
			slog.Warn("Failed to close the tree store", "error", err)
		}
	}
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
	store, reader, closeTrees := batchStores(cmd.Context(), dataDir, conn, read)
	closeStore := func() { closeTrees(); _ = db.ReleaseConn(read); _ = db.ReleaseConn(conn) }
	return store, reader, read, conn, closeStore, nil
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
	_, readConn, release, err := store.OwnerDB(cmd.Context(), identity.Owner, readConn, readConn)
	if err != nil {
		return err
	}
	defer release()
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
