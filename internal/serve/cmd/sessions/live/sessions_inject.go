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
"sessions list".`,
	Args: cobra.ExactArgs(1),
	Example: `
# Inline message
rush sessions inject pr-42 -m "also update the changelog"

# From a file
rush sessions inject pr-42 -f ./notes/next-step.md

# Interrupt the current turn and restart with this message
rush sessions inject pr-42 -m "stop, wrong approach" --interrupt

# Match by hash prefix, machine-readable result
rush sessions inject 8a3f0c -m "continue" --json
  `,
	RunE: sessionsInjectCmdRun,
}

func NewSessionsInjectCmd() *cobra.Command {
	cmd := cmdkit.DeepFreshCmd(sessionsInjectCmd)
	cmd.Flags().StringP("message", "m", "", "Message text to inject (mutually exclusive with --file)")
	cmd.Flags().StringP("file", "f", "", "Read message text from this file (mutually exclusive with --message)")
	cmd.Flags().Bool("interrupt", false, "Cancel the current turn and restart it with this message")
	cmd.Flags().Bool("json", false, "Emit a structured JSON result")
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
