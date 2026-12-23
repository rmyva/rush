package sesslive

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
)

var sessionsInjectCmd = &cobra.Command{
	Use:   "inject <session-id>",
	Short: "Inject a user message into a session from another process",
	Long: `Inject a message into a running (or at-rest) session as if the user
had typed it. The message is persisted immediately as a normal user
message — it renders in the web UI exactly like anything the user sends —
and a cross-process "pending inject" signal is queued so that whichever
process is currently running the session splices it into the live prompt.

The message text comes from either -m/--message (inline) or -f/--file
(read from a UTF-8 file). Exactly one of the two must be given.

If the session is currently running in another process, the message is
merged into its next provider request without restarting the turn. With
--interrupt the inject is marked so the running turn is cancelled and
restarted with the new message (interrupt handling itself lives in the
running process). A "rush run" loop waiting between turns (on a job, a
delegation or a retry) counts as running the session: the result says
running:true, between_turns:true and driver_pid (JSON), no turn is
running to interrupt, and the message reaches the loop's next turn if it
runs one (otherwise the session's next run). A session
waiting between turns on its own running background job or a live delegation
(the web case: no driver marker, no lock) counts too: running:true, and the
message reaches its next turn. If no process is running the session, the message is still persisted and will be picked up the next
time the session runs.

The <session-id> may be a full session id or a hash prefix as printed by
"sessions list".

Delivery status:

  rush sessions inject --status <message-id> [--session <id>] [--json]

reports the delivery status of a previously injected message. It is derived
purely from existing message rows (creation order in the session, ordered by
(created_at, rowid)) — no new table or migration is involved. The statuses:

  pending    the message is a persisted user message of the session, but no
             provider step has started since it was persisted: there is no
             assistant-role row after it in the session's message order.
  delivered  a provider step started after the message was persisted: the
             first assistant-role row after it in session order exists, so
             the injected message was in that step's input. The JSON result
             reports assistant_message_id (the first such row's id) and turn
             (the 1-based ordinal of the user message that opened that step).
             delivered proves a provider step started after the message was
             persisted and therefore that the message was in that step's
             input; it does NOT prove the model read or acted on it: the step
             may have failed or been cancelled, or the model may have ignored
             the message. A message persisted in the few milliseconds between a
             step assembling its input and creating its assistant row can read
             as delivered although it reaches the model only on the next step.
  unknown    the id is not a user message of that session (missing id, a
             message of another session, a deleted row, or a non-user row).

The exit code is 0 for all three statuses: callers must read the reported
status, not the exit code. --status cannot be combined with -m/--message,
-f/--file or --interrupt; pass the session as the positional <session-id> or
with --session.`,
	Args: sessionsInjectArgs,
	Example: `
# Inline message
rush sessions inject pr-42 -m "also update the changelog"

# From a file
rush sessions inject pr-42 -f ./notes/next-step.md

# Interrupt the current turn and restart with this message
rush sessions inject pr-42 -m "stop, wrong approach" --interrupt

# Match by hash prefix, machine-readable result
rush sessions inject 8a3f0c -m "continue" --json

# Delivery status of a previously injected message (exit code 0 for every status)
rush sessions inject --status 3f2b1a9e-... --session pr-42 --json

# Same, positional session, text output
rush sessions inject --status 3f2b1a9e-... pr-42
  `,
	RunE: sessionsInjectCmdRun,
}

// sessionsInjectArgs allows --status runs with zero positionals (the session
// comes from --session then); the inject path still needs exactly one.
func sessionsInjectArgs(cmd *cobra.Command, args []string) error {
	if statusFlag, _ := cmd.Flags().GetString("status"); statusFlag != "" {
		return cobra.MaximumNArgs(1)(cmd, args)
	}
	return cobra.ExactArgs(1)(cmd, args)
}

func NewSessionsInjectCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(sessionsInjectCmd)
	cmd.Flags().StringP("message", "m", "", "Message text to inject (mutually exclusive with --file)")
	cmd.Flags().StringP("file", "f", "", "Read message text from this file (mutually exclusive with --message)")
	cmd.Flags().Bool("interrupt", false, "Cancel the current turn and restart it with this message")
	cmd.Flags().Bool("json", false, "Emit a structured JSON result")
	cmd.Flags().String("status", "", "Report the delivery status of an injected message id instead of injecting")
	cmd.Flags().String("session", "", "Session id or hash prefix for --status (alternative to the positional <session-id>)")
	return cmd
}

// injectResult is the wire shape of `rush sessions inject --json`.
type injectResult struct {
	SessionID string `json:"session_id"`
	Hash      string `json:"hash"`
	MessageID string `json:"message_id"`
	Interrupt bool   `json:"interrupt"`
	Running   bool   `json:"running"`
	Status    string `json:"status"` // injected | queued-for-interrupt | persisted-offline
	// BetweenTurns: a live `rush run` loop drives the session but no turn is
	// running (it waits on a job, a delegation or a retry); DriverPID is the
	// loop's. The message reaches the loop's next turn, if it runs one.
	BetweenTurns bool `json:"between_turns,omitempty"`
	DriverPID    int  `json:"driver_pid,omitempty"`
}

func sessionsInjectCmdRun(cmd *cobra.Command, args []string) error {
	inline, _ := cmd.Flags().GetString("message")
	file, _ := cmd.Flags().GetString("file")
	interrupt, _ := cmd.Flags().GetBool("interrupt")
	asJSON, _ := cmd.Flags().GetBool("json")
	statusID, _ := cmd.Flags().GetString("status")
	sessionFlag, _ := cmd.Flags().GetString("session")

	if statusID != "" {
		return runSessionsInjectStatus(cmd, args, statusID, sessionFlag, asJSON)
	}

	text, err := resolveInjectText(inline, file)
	if err != nil {
		return err
	}

	a, err := cmdkit.SetupApp(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	guard := func(ctx context.Context, sessionID string) error {
		if a.DB == nil {
			return fmt.Errorf("session %q cannot be injected: durable batch question state unavailable; refusing inject", sessionID)
		}
		return cliInjectDurableQuestionGuard(ctx, a.DB(), sessionID)
	}
	sess, msg, err := doInject(cmd.Context(), a.Sessions, a.Messages, args[0], text, interrupt, guard)
	if err != nil {
		return err
	}

	// One classifier verdict decides "running" (R7C-3/R8C-4): in turn, or
	// live work between turns -- a live `rush run` loop, the session's own
	// running job, a live delegation, an open once schedule.
	act, actErr := a.SessionActivity(cmd.Context(), sess.ID)
	if actErr != nil {
		return actErr
	}
	v := act.Verdict
	running := sesskit.KindIsLive(v.Kind)
	loop := act.Facts.Driver
	var waitingOn string
	if running && loop == nil && v.Kind != session.ActivityInTurn {
		waitingOn = v.Description
	}

	status := "injected"
	switch {
	case !running:
		status = "persisted-offline"
	case interrupt:
		status = "queued-for-interrupt"
	}

	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		return enc.Encode(injectResult{
			SessionID: sess.ID,
			Hash:      coresession.HashID(sess.ID),
			MessageID: msg.ID,
			Interrupt: interrupt,
			Running:   running,
			Status:    status,

			BetweenTurns: loop != nil,
			DriverPID:    loopPID(loop),
		})
	}

	if loop != nil {
		verb, note := "injected into", ""
		if interrupt {
			verb = "queued for interrupt on"
			note = "; --interrupt has no running turn to cancel and applies when that turn starts"
		}
		fmt.Fprintf(os.Stderr, "%s session %s (%s): rush run PID %d drives it between turns; no turn is running now, so it reaches the loop's next turn (if it runs one, else the session's next run)%s\n",
			verb, sess.ID, cliout.Short(coresession.HashID(sess.ID)), loop.PID, note)
		return nil
	}

	if waitingOn != "" {
		waitingOn = "; no turn is running, the session is kept open by " + waitingOn + " and the message reaches its next turn"
	}
	switch status {
	case "persisted-offline":
		fmt.Fprintf(os.Stderr, "message persisted; no process is currently running this session — it will be picked up when the session next runs\n")
	case "queued-for-interrupt":
		fmt.Fprintf(os.Stderr, "queued for interrupt on session %s (%s)%s\n", sess.ID, cliout.Short(coresession.HashID(sess.ID)), waitingOn)
	default:
		fmt.Fprintf(os.Stderr, "injected into session %s (%s)%s\n", sess.ID, cliout.Short(coresession.HashID(sess.ID)), waitingOn)
	}
	return nil
}

// injectStatusResult is the wire shape of `rush sessions inject --status ... --json`.
type injectStatusResult struct {
	SessionID        string `json:"session_id"`
	Hash             string `json:"hash"`
	MessageID        string `json:"message_id"`
	Status           string `json:"status"` // pending | delivered | unknown
	AssistantMessage string `json:"assistant_message_id,omitempty"`
	Turn             int    `json:"turn,omitempty"`
}

// runSessionsInjectStatus reports the delivery status of a previously
// injected message id. It exits 0 (returns nil) for all three statuses —
// pending, delivered and unknown — so callers must read the reported status,
// not the exit code.
func runSessionsInjectStatus(cmd *cobra.Command, args []string, statusMessageID, sessionFlag string, asJSON bool) error {
	inline, _ := cmd.Flags().GetString("message")
	file, _ := cmd.Flags().GetString("file")
	interrupt, _ := cmd.Flags().GetBool("interrupt")
	if inline != "" || file != "" || interrupt {
		return fmt.Errorf("--status cannot be combined with -m/--message, -f/--file or --interrupt")
	}

	positional := ""
	if len(args) > 0 {
		positional = args[0]
	}
	if positional != "" && sessionFlag != "" && positional != sessionFlag {
		return fmt.Errorf("session given both positionally and with --session")
	}
	target := positional
	if target == "" {
		target = sessionFlag
	}
	if target == "" {
		return fmt.Errorf("--status needs the session: pass <session-id> positionally or --session <id>")
	}

	a, err := cmdkit.SetupApp(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	sess, err := cmdkit.ResolveSessionID(cmd.Context(), a.Sessions, target)
	if err != nil {
		return err
	}
	msgs, err := a.Messages.List(cmd.Context(), sess.ID)
	if err != nil {
		return err
	}

	status, assistantID, turn := injectDeliveryStatus(msgs, statusMessageID)

	if asJSON {
		enc := json.NewEncoder(cmd.OutOrStdout())
		return enc.Encode(injectStatusResult{
			SessionID:        sess.ID,
			Hash:             coresession.HashID(sess.ID),
			MessageID:        statusMessageID,
			Status:           status,
			AssistantMessage: assistantID,
			Turn:             turn,
		})
	}

	switch status {
	case "delivered":
		fmt.Fprintf(cmd.OutOrStdout(), "delivered: message %s is in the input of provider step %d in session %s; first assistant message after it: %s\n", statusMessageID, turn, sess.ID, assistantID)
	case "pending":
		fmt.Fprintf(cmd.OutOrStdout(), "pending: message %s was persisted in session %s; no provider step has started since\n", statusMessageID, sess.ID)
	default:
		fmt.Fprintf(cmd.OutOrStdout(), "unknown: message %s is not a user message of session %s\n", statusMessageID, sess.ID)
	}
	return nil
}

// injectDeliveryStatus derives the delivery status of messageID from the
// session's message rows. List returns the rows oldest-first in a
// deterministic (created_at, rowid) order; ids are random UUIDs, so they are
// never compared — only slice order matters. The injected row must be a user
// row; an assistant-role row after it means a provider step started after it
// was persisted (the message was in that step's input). The returned turn is
// the 1-based ordinal of the user message that opened that step.
func injectDeliveryStatus(msgs []message.Message, messageID string) (status, assistantID string, turn int) {
	i := -1
	for idx, m := range msgs {
		if m.ID == messageID && m.Role == message.User {
			i = idx
			break
		}
	}
	if i == -1 {
		return "unknown", "", 0
	}
	for j := i + 1; j < len(msgs); j++ {
		if msgs[j].Role == message.Assistant {
			users := 0
			for _, m := range msgs[:j+1] {
				if m.Role == message.User {
					users++
				}
			}
			return "delivered", msgs[j].ID, users
		}
	}
	return "pending", "", 0
}

func loopPID(d *sessionhosts.SessionDriver) int {
	if d == nil {
		return 0
	}
	return int(d.PID)
}

// resolveInjectText validates the -m/-f pair (exactly one required) and
// returns the message text, reading from the file when -f is given.
func resolveInjectText(inline, file string) (string, error) {
	switch {
	case inline == "" && file == "":
		return "", fmt.Errorf("no message given: pass exactly one of -m/--message or -f/--file")
	case inline != "" && file != "":
		return "", fmt.Errorf("both -m/--message and -f/--file given: pass exactly one")
	}
	text := inline
	if file != "" {
		data, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("failed to read message file %s: %w", file, err)
		}
		text = string(data)
	}
	if text == "" {
		return "", fmt.Errorf("message text is empty")
	}
	return text, nil
}

// doInject resolves the session, persists a normal user message (so the web
// UI renders it as user-typed), and queues the cross-process pending-inject
// signal referencing that message row. Split out from RunE so it is testable
// without a full app/config bootstrap.
func doInject(
	ctx context.Context,
	sessions coresession.Service,
	messages message.Service,
	idOrHash, text string,
	interrupt bool,
	guards ...func(context.Context, string) error,
) (coresession.Session, message.Message, error) {
	sess, err := cmdkit.ResolveSessionID(ctx, sessions, idOrHash)
	if err != nil {
		return coresession.Session{}, message.Message{}, err
	}
	for _, guard := range guards {
		if guard != nil {
			if err := guard(ctx, sess.ID); err != nil {
				return coresession.Session{}, message.Message{}, err
			}
		}
	}

	// An interrupt cannot reach a tree session yet: refuse before the message
	// is saved.
	if interrupt {
		if err := routed.RequireShared(ctx, sessions, sess.ID); err != nil {
			return coresession.Session{}, message.Message{}, err
		}
	}

	// Mirrors sessionAgent.createUserMessage's CreateMessageParams shape so
	// the message renders identically to anything the user sends.
	msg, err := messages.Create(ctx, sess.ID, message.CreateMessageParams{
		// CLI inject is its own entry channel, even into an SDK/web-created session.
		Origin: message.OriginCLI,
		Role:   message.User,
		Parts:  []message.ContentPart{message.TextContent{Text: text}},
	})
	if err != nil {
		return coresession.Session{}, message.Message{}, fmt.Errorf("failed to create user message: %w", err)
	}

	if err := sessions.CreatePendingInject(ctx, coresession.PendingInject{
		SessionID: sess.ID,
		MessageID: msg.ID,
		Content:   text,
		Interrupt: interrupt,
	}); err != nil {
		return coresession.Session{}, message.Message{}, fmt.Errorf("failed to queue pending inject: %w", err)
	}
	return sess, msg, nil
}

// cliInjectDurableQuestionGuard refuses generic CLI injection into a child
// with an outstanding durable batch question before any message or pending
// inject is created. It calls the one shared fail-closed batchlife guard.
func cliInjectDurableQuestionGuard(ctx context.Context, writer *sql.DB, sessionID string) error {
	if writer == nil {
		return fmt.Errorf("session %q cannot be injected: durable batch question state unavailable; refusing inject", sessionID)
	}
	facts := batchlife.NewBatchCutoverNodeFacts(nil, nil, writer)
	if err := batchlife.RefuseDurableQuestionAction(ctx, facts, sessionID, batchlife.DurableQuestionScopeChild); err != nil {
		return fmt.Errorf("session %q cannot be injected: %w", sessionID, err)
	}
	return nil
}
