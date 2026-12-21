package sessstate

// The `rush sessions status <id>` subcommand: one machine-callable snapshot
// answering, in a single read-only call, whether the session's process is
// still alive, what phase it is in, how long since its last real activity,
// whether it has live children, and whether its associated batch work is
// terminal.
//
// Strictly read-only: no lock is acquired, no database row is written, and
// nothing is pruned. The snapshot never claims more than its evidence
// proves -- any state the evidence could not establish is reported as the
// literal value "unknown", never as a guess. A recorded ended_reason is a
// database fact, not proof that a process physically exited, so
// process.alive stays "unknown" in that case; the "crashed" phase is only
// ever set from a real dead-PID or dead-host probe.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	sessobs "github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sessobs"
	session "github.com/PHPCraftdream/rush/internal/session"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionfacts "github.com/PHPCraftdream/rush/internal/session/state/sessionfacts"
	sessionhosts "github.com/PHPCraftdream/rush/internal/session/state/sessionhosts"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
)

var sessionsStatusCmd = &cobra.Command{
	Use:   "status <id>",
	Short: "One snapshot: process liveness, phase, activity age, children, batch state — with honest unknowns",
	Long: `Print one snapshot of a session: is its process still alive, what
phase is it in, how long since real activity, does it have live
children, and is its batch work terminal.

Strictly READ-ONLY: this command acquires no lock, writes no database
row, and prunes nothing. It reads the session row (including the
recorded ended_reason), the session lock fact (a real OS liveness
probe of the recorded holder PID), run-driver markers plus host lock
probes, live batch roots through the shared batch live reader (the
same read "sessions why" and "sessions jobs" use), open wake
schedules, messages and tool calls, call-tree activity across
sub-agent descendants, pending child-question notices, and the
sub-session tree.

If the id is not in the selected store, the known stores are searched (--store,
repeatable, adds candidates; a store another run created with its own --data-dir
is only reachable via --store <path>). When found elsewhere the report comes
read-only from that store, after a "found in store <path>" line (relative to the main checkout).
Honesty rule: any state the evidence could not establish is reported
as the literal value "unknown" -- never a guess. A recorded
ended_reason is a database fact, NOT proof that a process exited, so
process.alive stays "unknown" when the only end evidence is a recorded
reason or an absent lock. The "crashed" phase is deliberately part of
this command's vocabulary beyond the base five phases (turn,
between_turns, waiting, idle, finished): it is only ever set from a
real dead-PID or dead-host probe, so a script can assert on it without
re-deriving a crash from absence of evidence. Peak hours (an ended_reason
of peak_hours) renders as the paused phase, and an unknown ended_reason
stays the finished phase with its verbatim reason in exit_reason.

Phases: turn | between_turns | waiting | idle | finished | paused |
crashed | unknown. Model-step states: waiting | reasoning | writing |
tool_input | interrupted | unknown. An unfinished message is reported
as interrupted only when process.alive is confirmed false; unavailable
process liveness is reported as unknown.`,
	Args: cobra.ExactArgs(1),
	Example: `
# One snapshot of a session's process, phase, children and batch work
rush sessions status pr-42

# Machine-readable; assert on it from an orchestrator script
rush sessions status pr-42 --json | jq '.phase, .process.alive, .batch.terminal'

# Same, by hash prefix
rush sessions status 8a3f0c --json
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		return sessionsStatusCmdRun(cmd, args)
	},
}

var sessionsStatusFlagsOnce sync.Once

func NewSessionsStatusCmd() *cobra.Command {
	sessionsStatusFlagsOnce.Do(func() {
		sessionsStatusCmd.Flags().Bool("json", false, "Emit a single JSON object instead of text")
		sessionsStatusCmd.Flags().StringSlice("store", nil, "Additional store data directory to search when the id is not in the selected store (repeatable)")
	})
	cmd := cmdkit.DeepFreshCmd(sessionsStatusCmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return sessionsStatusCmdRun(cmd, args)
	}
	return cmd
}

// sessionStatusProcess is the process half of the snapshot. Alive is true
// only with live evidence, false only from a real probe result, and the
// literal string "unknown" when there is nothing to probe.
type sessionStatusProcess struct {
	Alive     any    `json:"alive"`      // true | false | "unknown"
	DriverPID *int64 `json:"driver_pid"` // nil when there is no run-driver marker
	Evidence  string `json:"evidence"`
}

// sessionStatusLastTool names the newest tool call and how long ago its
// message was persisted. StepCanceled marks a call whose step ended
// canceled: fantasy runs tools only after a step's stream completes, so
// such a call never executed.
type sessionStatusLastTool struct {
	Name         string `json:"name"`
	AgeSeconds   int64  `json:"age_seconds"`
	StepCanceled bool   `json:"step_canceled,omitempty"`
}

// sessionStatusModelStep describes the newest assistant message while it
// is still unfinished: what the model is doing in the step in flight.
// State is "waiting" (no output yet), "reasoning", "writing" or
// "tool_input" (a tool call is still streaming its arguments). A confirmed
// dead process makes an unfinished record "interrupted"; unavailable
// process liveness is "unknown" rather than a claim about current work.
type sessionStatusModelStep struct {
	State          string `json:"state"`
	Tool           string `json:"tool,omitempty"`
	Seconds        int64  `json:"seconds"`
	ReasoningChars int    `json:"reasoning_chars"`
	TextChars      int    `json:"text_chars"`
}

// sessionStatusChildren summarizes the session's delegation tree. The
// nullable counts are nil exactly when the read behind them failed, so a
// failed read can never read as a fabricated zero.
type sessionStatusChildren struct {
	Live          int  `json:"live"`           // live delegation rows in the tree
	Total         *int `json:"total"`          // distinct descendant sessions ever; nil when the walk failed
	HeldQuestions *int `json:"held_questions"` // nil when the notice read failed
}

// sessionStatusBatchRoot is one batch root of the session: identity, the
// observed state (the why renderer's vocabulary, cancelling and
// disappeared included), and whether it is nonterminal held work.
type sessionStatusBatchRoot struct {
	RootID         string                       `json:"root_id"`
	State          string                       `json:"state"`
	Held           bool                         `json:"held"`
	ToolCallID     string                       `json:"tool_call_id,omitempty"`
	AgeSeconds     int64                        `json:"age_seconds"`
	OutstandingJob *sessionStatusOutstandingJob `json:"outstanding_job,omitempty"`
}

// sessionStatusBatch answers "is the batch work terminal" with the same
// conservative tri-state as the process block: an incomplete read is the
// literal "unknown", never proof of completion.
type sessionStatusBatch struct {
	Terminal any                      `json:"terminal"` // true | false | "unknown"
	Roots    []sessionStatusBatchRoot `json:"roots"`
}

// sessionStatusReport is the snapshot: the JSON wire shape of
// `rush sessions status <id> --json` and the struct the text renderer reads.
type sessionStatusReport struct {
	SessionID            string                      `json:"session_id"`
	Phase                string                      `json:"phase"`
	Process              sessionStatusProcess        `json:"process"`
	LastTool             *sessionStatusLastTool      `json:"last_tool"`
	ModelStep            *sessionStatusModelStep     `json:"model_step"`
	SecondsSinceActivity *int64                      `json:"seconds_since_activity"`
	Children             sessionStatusChildren       `json:"children"`
	Batch                sessionStatusBatch          `json:"batch"`
	DelegationActivity   *sesskit.DelegationActivity `json:"delegation_activity,omitempty"`
	ExitReason           string                      `json:"exit_reason,omitempty"`
	Sources              []string                    `json:"sources"`
	Notes                []string                    `json:"notes,omitempty"`
}

func sessionsStatusCmdRun(cmd *cobra.Command, args []string) error {
	// Keep the config-only models-integrity gate setupApp applied; the
	// store is then opened by the strictly read-only observer below.
	cwd, err := cmdkit.ResolveCwd(cmd)
	if err != nil {
		return err
	}
	if err := cmdkit.CheckObserverGatesAt(cwd, cmd); err != nil {
		return err
	}
	// Strictly read-only observer: no writer-init/migrate lock, no
	// migration, no recovery. Missing/incompatible/locked store reports
	// unavailable instead of being created.
	dataDir, err := sessobs.ResolveDataDirFrom(cwd, cmd)
	if err != nil {
		return err
	}
	obs, err := sessobs.Open(cmd.Context(), dataDir)
	if err != nil {
		return err
	}
	defer obs.Close()
	a := obs.App

	asJSON, err := cmd.Flags().GetBool("json")
	if err != nil {
		return err
	}
	sess, sessErr := cmdkit.ResolveSessionID(cmd.Context(), a.Sessions, args[0])
	if sessErr != nil {
		// Fallback: search the other stores read-only (selected-store output is unchanged).
		hit, probes, ferr := sessobs.FindSessionInStores(cmd.Context(), cwd, cmd, sessobs.StoreFlag(cmd), args[0])
		if ferr != nil {
			return ferr
		}
		if hit == nil {
			return sessobs.NotFoundAcrossStores(args[0], sessErr, probes)
		}
		defer hit.Observer.Close()
		if asJSON {
			fmt.Fprintln(os.Stderr, "found in store", hit.Label)
		} else {
			fmt.Fprintln(os.Stdout, "found in store", hit.Label)
		}
		_ = obs.Close()
		obs, a, dataDir, sess = hit.Observer, hit.Observer.App, hit.Observer.DataDir, hit.Session
	}

	rep, err := sessionsStatusSnapshotObserved(cmd.Context(), a, dataDir, sess.ID, time.Now(), obs)
	if err != nil {
		return err
	}
	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(rep)
	}
	renderSessionsStatusReport(os.Stdout, rep)
	return nil
}

// sessionsStatusSnapshot is the testable core of `rush sessions status`:
// it takes the app services, the resolved data directory (for the locks
// dir), the session id, and a clock (now), so tests can drive it with a
// hand-built *app.App and a t.TempDir() without spinning up cobra.
//
// It must tolerate a nil a.Messages and a nil or absent a.DB (a configless
// test App): every degraded read becomes an unknown plus a note, never a
// panic and never a fabricated fact. The returned error is always nil — a
// failed read is a reported unknown, not a command failure.
func sessionsStatusSnapshot(ctx context.Context, a *app.App, dataDir, sessionID string, now time.Time) (sessionStatusReport, error) {
	return sessionsStatusSnapshotObserved(ctx, a, dataDir, sessionID, now, nil)
}

// sessionsStatusSnapshotObserved adds the lane-1 read-only observer handle
// delegation evidence is read through; nil keeps the old snapshot shape.
func sessionsStatusSnapshotObserved(ctx context.Context, a *app.App, dataDir, sessionID string, now time.Time, obs *sessobs.Observer) (sessionStatusReport, error) {
	rep := sessionStatusReport{SessionID: sessionID}
	var notes []string

	// Phase and facts: the shared session-activity reader collects the lock,
	// driver and live-work facts in one batched pass. A failed read degrades
	// to "unknown" with a note; it never fails the snapshot.
	act, actErr := a.SessionActivity(ctx, sessionID)
	var facts sessionfacts.ActivityFacts
	lockRead := false
	if actErr != nil {
		rep.Phase = "unknown"
		notes = append(notes, fmt.Sprintf("session activity read failed: %v", actErr))
		rep.Process = sessionStatusProcess{
			Alive:    "unknown",
			Evidence: fmt.Sprintf("session facts could not be read: %v", actErr),
		}
	} else {
		facts = act.Facts
		lockRead = true
		rep.Phase = sessionsStatusPhase(act.Verdict)
		rep.Process = sessionsStatusProcessBlock(facts, &notes)
	}

	// Last tool and the step in flight, from one read of the messages.
	msgs, msgsRead := sessionsStatusMessages(ctx, a, sessionID, &notes)
	rep.LastTool = sessionsStatusLastTool(msgs, now)
	rep.ModelStep = sessionsStatusModelStep(msgs, now, rep.Process.Alive)

	// Freshness: the freshest of the call-tree activity (sub-agent aware)
	// and the session lock heartbeat mtime. The field never names the
	// winner; the contributing snapshots land in sources instead.
	tree := sesskit.CallTreeActivity{}
	if a.Sessions != nil {
		tree = sesskit.ComputeCallTreeActivity(ctx, a, sessionID)
	}
	var quiet *int64
	if tree.LatestUnix > 0 {
		age := int64(now.Sub(time.Unix(tree.LatestUnix, 0)).Seconds())
		quiet = &age
	}
	pulse, pulseFound := lockPulseAge(dataDir, sessionID, now)
	if pulseFound {
		age := int64(pulse.Seconds())
		if quiet == nil || age < *quiet {
			quiet = &age
		}
	}
	rep.SecondsSinceActivity = quiet

	// Children: live delegation rows from the facts, the pending
	// child-question count from the notice store, and the distinct
	// descendant count from a bounded breadth-first walk.
	children := sessionStatusChildren{Live: facts.LiveDelegations}
	questionsRead := false
	if reader := sesskit.SessionQuestionReaderForApp(a); reader == nil {
		notes = append(notes, "child question reader unavailable (no database handle)")
	} else if qs, err := reader.PendingChildQuestions(ctx, sessionID); err != nil {
		notes = append(notes, fmt.Sprintf("child question read failed: %v", err))
	} else {
		n := len(qs)
		children.HeldQuestions = &n
		questionsRead = true
	}
	walkOK := false
	if a.Sessions == nil {
		notes = append(notes, "sub-session walk failed: no session service")
	} else if total, err := sessionsStatusSubSessionTotal(ctx, a.Sessions, sessionID); err != nil {
		notes = append(notes, fmt.Sprintf("sub-session walk failed: %v", err))
	} else {
		children.Total = &total
		walkOK = true
	}
	rep.Children = children

	// Batch: the exact same live read `sessions why` and `sessions jobs`
	// use. Unknown beats live beats terminal, and a configless App (no
	// database handle) is an explicit unknown, never "no work".
	batchFacts := sesskit.BatchRuntimeFacts(ctx, a, dataDir, []string{sessionID})
	f := batchFacts[sessionID]
	batch := sessionStatusBatch{Roots: []sessionStatusBatchRoot{}}
	if a.DB == nil {
		notes = append(notes, "batch facts unavailable (no database handle)")
	}
	switch {
	case f.Unknown:
		batch.Terminal = "unknown"
		notes = append(notes, "batch read incomplete; live batch work unknown")
	case f.Live:
		batch.Terminal = false
	default:
		batch.Terminal = true
	}
	for _, r := range f.Roots {
		batch.Roots = append(batch.Roots, statusBatchRoot(r, now))
	}
	rep.Batch = batch

	// Gated on the delegating verdict and held batch evidence; facts are separate.
	if obs != nil && rep.Phase == "waiting" && (f.Live || len(f.Roots) > 0) {
		ev := sesskit.ReadDelegationEvidence(ctx, obs, []string{sessionID})[sessionID]
		workers := sesskit.DelegationLiveWorkerIDs(ev)
		hasQuestion := f.AwaitingAnswer()
		if children.HeldQuestions != nil && *children.HeldQuestions > 0 {
			hasQuestion = true
		}
		kind, detail := sesskit.DelegationWaitForBatch(act.Verdict.WaitingOn, hasQuestion, f.Roots)
		activity := sesskit.ReduceDelegationActivity(sesskit.DelegationActivityInput{
			Evidence:   ev,
			Now:        now.Unix(),
			Alive:      sesskit.DelegationWorkerLiveness(ctx, a, workers),
			Pulse:      sesskit.DelegationWorkerPulses(dataDir, workers),
			Total:      children.Total,
			WaitKind:   kind,
			WaitDetail: detail,
		})
		rep.DelegationActivity = &activity
	}

	// Exit reason: a recorded database fact only. It never feeds the
	// process verdict; EndUnreadable is a note, never an end fact.
	rep.ExitReason = facts.EndedReason
	if facts.EndUnreadable {
		notes = append(notes, "ended reason could not be read")
	}

	rep.Sources = sessionsStatusSources(sessionStatusSourceFlags{
		LockRead:        lockRead,
		DriverSeen:      facts.Driver != nil || facts.DeadHostDriver,
		BatchNodesRead:  a.DB != nil,
		HasSchedules:    len(facts.OpenSchedules) > 0,
		PulseFound:      pulseFound,
		MessagesRead:    msgsRead,
		TreeHasActivity: tree.LatestUnix > 0,
		QuestionsRead:   questionsRead,
		WalkOK:          walkOK,
		DelegationRead:  rep.DelegationActivity != nil,
	})
	rep.Notes = notes
	return rep, nil
}

// sessionsStatusSourceFlags carries the per-source contribution facts the
// snapshot gathered, so the sources list can be assembled in one fixed
// order: only sources that actually contributed evidence appear, and the
// order is stable for script diffing.
type sessionStatusSourceFlags struct {
	LockRead        bool
	DriverSeen      bool
	BatchNodesRead  bool
	HasSchedules    bool
	PulseFound      bool
	MessagesRead    bool
	TreeHasActivity bool
	QuestionsRead   bool
	WalkOK          bool
	DelegationRead  bool
}

// sessionsStatusSources assembles the sources list in the fixed order the
// command documents.
func sessionsStatusSources(f sessionStatusSourceFlags) []string {
	out := []string{"session_db"}
	if f.LockRead {
		out = append(out, "session_lock")
	}
	if f.DriverSeen {
		out = append(out, "driver_markers")
	}
	if f.BatchNodesRead {
		out = append(out, "batch_nodes")
	}
	if f.HasSchedules {
		out = append(out, "wake_schedules")
	}
	if f.PulseFound {
		out = append(out, "heartbeat")
	}
	if f.MessagesRead {
		out = append(out, "messages")
	}
	if f.TreeHasActivity {
		out = append(out, "call_tree_activity")
	}
	if f.QuestionsRead {
		out = append(out, "child_questions")
	}
	if f.WalkOK {
		out = append(out, "sub_sessions")
	}
	if f.DelegationRead {
		out = append(out, "delegation_evidence")
	}
	return out
}

// sessionsStatusPhase maps the shared classifier's verdict onto the
// command's phase vocabulary. "crashed" is kept deliberately: the
// classifier only produces it from a real dead-PID or dead-host probe, and
// a script should not have to re-derive a crash from absence of evidence.
// "paused" is issued ONLY for the ended_reason peak_hours; "finished"
// stays for every other recorded reason, including ones this binary does
// not know (the reason is visible verbatim in exit_reason). An
// unrecognized kind (a future verdict) maps to "unknown".
func sessionsStatusPhase(v sessionfacts.ActivityVerdict) string {
	switch v.Kind {
	case session.ActivityInTurn:
		return "turn"
	case session.ActivityBetweenTurns:
		return "between_turns"
	case session.ActivityDelegating:
		return "waiting"
	case session.ActivityEnded:
		if v.EndedReason == endedReasonPeakHours {
			return "paused"
		}
		return "finished"
	case session.ActivityIdle:
		return "idle"
	case session.ActivityCrashed:
		return "crashed"
	}
	return "unknown"
}

// sessionsStatusProcessBlock decides the process block from already-read
// facts. Alive is true only on live evidence (a run-driver marker whose
// host lock probe says alive, or a held session lock whose recorded PID
// passed a real OS liveness probe), false only from a real probe result (a
// dead recorded PID, or a driver marker naming a dead host), and the
// literal string "unknown" whenever there is nothing to probe: an absent,
// released or unreadable lock plus no driver marker proves nothing about
// physical process exit, and a recorded ended_reason is a database fact,
// not an exit proof.
func sessionsStatusProcessBlock(f sessionfacts.ActivityFacts, notes *[]string) sessionStatusProcess {
	p := sessionStatusProcess{Alive: "unknown"}
	switch {
	// Alive/dead driver probe statuses stay precedence-first: a real probe
	// result outranks the session lock even when a held lock's PID contradicts it.
	case f.Driver != nil:
		pid := f.Driver.PID
		p.DriverPID = &pid
		switch f.Driver.Status {
		case sessionhosts.HostStatusAlive:
			p.Alive = true
			p.Evidence = fmt.Sprintf(
				"rush run driver marker: PID %d on host %s, host lock probe says the host is alive",
				pid, cliout.Short(f.Driver.HostID))
		case sessionhosts.HostStatusDead:
			p.Alive = false
			p.Evidence = fmt.Sprintf(
				"rush run driver marker: PID %d on host %s, host lock probe says the host is dead",
				pid, cliout.Short(f.Driver.HostID))
		case sessionhosts.HostStatusUnknown:
			p.Evidence = fmt.Sprintf(
				"rush run driver marker: PID %d on host %s, host lock probe is unknown",
				pid, cliout.Short(f.Driver.HostID))
			if f.Lock.Kind == session.LockHeld {
				p.Alive = true
				p.Evidence += fmt.Sprintf(
					"; session lock held by PID %d, so the holder process is alive",
					f.Lock.PID)
				*notes = append(*notes, fmt.Sprintf(
					"host lock probe unknown for driver host %s",
					cliout.Short(f.Driver.HostID)))
			} else {
				*notes = append(*notes, fmt.Sprintf(
					"host lock probe unknown for driver host %s; process liveness could not be established",
					cliout.Short(f.Driver.HostID)))
			}
		default:
			p.Evidence = fmt.Sprintf(
				"rush run driver marker: PID %d on host %s, host lock probe returned an unrecognized status",
				pid, cliout.Short(f.Driver.HostID))
			if f.Lock.Kind == session.LockHeld {
				p.Alive = true
				p.Evidence += fmt.Sprintf(
					"; session lock held by PID %d, so the holder process is alive",
					f.Lock.PID)
				*notes = append(*notes, fmt.Sprintf(
					"host lock probe returned an unrecognized status for driver host %s",
					cliout.Short(f.Driver.HostID)))
			} else {
				*notes = append(*notes, fmt.Sprintf(
					"host lock probe returned an unrecognized status for driver host %s; process liveness could not be established",
					cliout.Short(f.Driver.HostID)))
			}
		}
	case f.Lock.Kind == session.LockHeld:
		p.Alive = true
		p.Evidence = fmt.Sprintf(
			"session lock held by PID %d; OS liveness probe says the holder process is alive",
			f.Lock.PID)
	case f.Lock.Kind == session.LockDead:
		p.Alive = false
		p.Evidence = fmt.Sprintf(
			"session lock records PID %d; OS liveness probe says that process is not alive",
			f.Lock.PID)
	case f.DeadHostDriver:
		p.Alive = false
		p.Evidence = "a driver marker names a host whose lock probe says it is dead"
	default:
		ev := "no live-process evidence to probe: the session lock is absent or released and no driver marker exists"
		if f.EndedReason != "" {
			ev += fmt.Sprintf(
				"; ended_reason %q is a recorded database fact, not proof that a process exited",
				f.EndedReason)
		}
		if f.Lock.Kind == session.LockUnknown {
			ev += "; session lock state could not be read (fail-open)"
			*notes = append(*notes, "session lock state could not be read (fail-open)")
		}
		p.Evidence = ev
	}
	for _, u := range f.Unreadable {
		*notes = append(*notes, fmt.Sprintf("live-work fact could not be read: %s", u))
	}
	return p
}

// sessionsStatusMessages reads the session's messages once for the last
// tool and the step in flight. A nil message service or a failed read
// yields nil plus a note; the bool reports whether the read succeeded.
func sessionsStatusMessages(ctx context.Context, a *app.App, sessionID string, notes *[]string) ([]message.Message, bool) {
	if a.Messages == nil {
		*notes = append(*notes, "messages could not be read: no message service")
		return nil, false
	}
	msgs, err := a.Messages.List(ctx, sessionID)
	if err != nil {
		*notes = append(*notes, fmt.Sprintf("messages could not be read: %v", err))
		return nil, false
	}
	return msgs, true
}

// sessionsStatusLastTool picks the newest ToolCall part: message recency
// is latestMessageUnix (created/updated, the timestamp that moves during
// an in-flight turn), and within a message the last call in part order
// wins. A session that never made a tool call yields nil (verifiable
// absence, not an error).
func sessionsStatusLastTool(msgs []message.Message, now time.Time) *sessionStatusLastTool {
	var newestUnix int64
	var name string
	canceled := false
	found := false
	for i := range msgs {
		calls := msgs[i].ToolCalls()
		if len(calls) == 0 {
			continue
		}
		ts := sesskit.LatestMessageUnix(msgs[i])
		if !found || ts >= newestUnix {
			found = true
			newestUnix = ts
			name = calls[len(calls)-1].Name
			canceled = msgs[i].FinishReason() == message.FinishReasonCanceled
		}
	}
	if !found {
		return nil
	}
	age := int64(now.Sub(time.Unix(newestUnix, 0)).Seconds())
	return &sessionStatusLastTool{Name: name, AgeSeconds: age, StepCanceled: canceled}
}

// sessionsStatusModelStep reports the newest assistant message when it is
// still unfinished. Only a process confirmed alive can have a current model
// step; a confirmed-dead process reports the unfinished record as interrupted,
// and unavailable liveness reports unknown. Among open parts, the last part in
// arrival order determines the step. The age counts from an active reasoning
// start when the provider stamped one, otherwise from message creation.
func sessionsStatusModelStep(msgs []message.Message, now time.Time, processAlive any) *sessionStatusModelStep {
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if m.Role != message.Assistant {
			continue
		}
		if m.IsFinished() {
			return nil
		}
		step := &sessionStatusModelStep{
			State:          "waiting",
			ReasoningChars: utf8.RuneCountInString(m.FullReasoningText()),
			TextChars:      utf8.RuneCountInString(m.FullText()),
		}
		recordTime := sesskit.LatestMessageUnix(m)
		if processAlive == false {
			step.State = "interrupted"
			step.Seconds = max(int64(now.Sub(time.Unix(recordTime, 0)).Seconds()), 0)
			return step
		}
		alive, ok := processAlive.(bool)
		if !ok || !alive {
			step.State = "unknown"
			step.Seconds = max(int64(now.Sub(time.Unix(recordTime, 0)).Seconds()), 0)
			return step
		}

		var reasoningStartedAt int64
		for _, part := range m.Parts {
			switch p := part.(type) {
			case message.TextContent:
				if p.Text != "" {
					step.State = "writing"
					step.Tool = ""
					reasoningStartedAt = 0
				}
			case message.ReasoningContent:
				if p.FinishedAt == 0 {
					step.State = "reasoning"
					step.Tool = ""
					reasoningStartedAt = p.StartedAt
				}
			case message.ToolCall:
				if !p.Finished {
					step.State = "tool_input"
					step.Tool = p.Name
					reasoningStartedAt = 0
				}
			}
		}

		start := m.CreatedAt
		if step.State == "reasoning" && reasoningStartedAt > 0 {
			start = reasoningStartedAt
		}
		step.Seconds = max(int64(now.Sub(time.Unix(start, 0)).Seconds()), 0)
		return step
	}
	return nil
}

// sessionsStatusSubSessionTotal counts the DISTINCT descendant sessions
// reachable from rootID through parent-child links: a breadth-first walk
// with a visited set, one ListSubSessions per level, and a depth cap
// mirroring the watch walk's cycle guard, so an accidental parent/child
// cycle in the data must terminate. A level read error aborts the walk
// with the error so the caller can report what it knows instead of a
// fabricated count.
func sessionsStatusSubSessionTotal(ctx context.Context, svc coresession.Service, rootID string) (int, error) {
	const maxDepth = 16
	total := 0
	seen := map[string]bool{rootID: true}
	frontier := []string{rootID}
	for depth := 0; depth < maxDepth && len(frontier) > 0; depth++ {
		var next []string
		for _, parent := range frontier {
			children, err := svc.ListSubSessions(ctx, parent)
			if err != nil {
				return 0, err
			}
			for _, ch := range children {
				if seen[ch.ID] {
					continue
				}
				seen[ch.ID] = true
				total++
				next = append(next, ch.ID)
			}
		}
		frontier = next
	}
	return total, nil
}

// aliveWord renders the tri-state process verdict for the text output.
func aliveWord(alive any) string {
	if v, ok := alive.(bool); ok {
		if v {
			return "alive"
		}
		return "dead"
	}
	return "unknown"
}

// batchWord renders the tri-state batch verdict for the text output.
func batchWord(terminal any) string {
	if v, ok := terminal.(bool); ok {
		if v {
			return "terminal"
		}
		return "live"
	}
	return "unknown"
}

// intOrUnknown renders a nullable count: "(unknown)" when the read behind
// it failed, the number otherwise.
func intOrUnknown(p *int) string {
	if p == nil {
		return "(unknown)"
	}
	return strconv.Itoa(*p)
}

// renderSessionsStatusReport writes the plain-text rendering of a snapshot
// to w. It takes an io.Writer so tests can drive it without cobra or a
// captured stdout.
func renderSessionsStatusReport(w io.Writer, rep sessionStatusReport) {
	fmt.Fprintf(w, "session: %s (hash %s)\n", rep.SessionID, cliout.Short(coresession.HashID(rep.SessionID)))
	fmt.Fprintf(w, "phase: %s\n", rep.Phase)
	fmt.Fprintf(w, "process: %s — %s\n", aliveWord(rep.Process.Alive), rep.Process.Evidence)
	if rep.Process.DriverPID != nil {
		fmt.Fprintf(w, "driver pid: %d\n", *rep.Process.DriverPID)
	} else {
		fmt.Fprintln(w, "driver pid: (none)")
	}
	if rep.LastTool != nil {
		suffix := ""
		if rep.LastTool.StepCanceled {
			suffix = " (its step was canceled; the call never ran)"
		}
		fmt.Fprintf(w, "last tool: %s %s ago%s\n",
			rep.LastTool.Name, sesskit.FormatDurationShort(time.Duration(rep.LastTool.AgeSeconds)*time.Second), suffix)
	} else {
		fmt.Fprintln(w, "last tool: (none)")
	}
	fmt.Fprintf(w, "model step: %s\n", modelStepLine(rep.ModelStep))
	if rep.SecondsSinceActivity != nil {
		fmt.Fprintf(w, "quiet for: %ds\n", *rep.SecondsSinceActivity)
	} else {
		fmt.Fprintln(w, "quiet for: (no activity evidence)")
	}
	fmt.Fprintf(w, "children: live %d, total %s, held questions %s\n",
		rep.Children.Live, intOrUnknown(rep.Children.Total), intOrUnknown(rep.Children.HeldQuestions))
	fmt.Fprintf(w, "batch: %s — %d root(s)", batchWord(rep.Batch.Terminal), len(rep.Batch.Roots))
	if len(rep.Batch.Roots) > 0 {
		parts := make([]string, 0, len(rep.Batch.Roots))
		for _, r := range rep.Batch.Roots {
			state := r.State
			if r.Held {
				state += " (held)"
			}
			parts = append(parts, batchRootPart(r, state))
		}
		fmt.Fprintf(w, "; %s", strings.Join(parts, ", "))
	}
	fmt.Fprintln(w)
	renderDelegationActivity(w, rep.DelegationActivity)
	if rep.ExitReason != "" {
		if label := endedStatusLabel(rep.ExitReason); label != rep.ExitReason {
			fmt.Fprintf(w, "exit reason: %s (%s)\n", rep.ExitReason, label)
		} else {
			fmt.Fprintf(w, "exit reason: %s\n", rep.ExitReason)
		}
	} else {
		fmt.Fprintln(w, "exit reason: (none)")
	}
	fmt.Fprintf(w, "sources: %s\n", strings.Join(rep.Sources, ", "))
	if len(rep.Notes) == 0 {
		fmt.Fprintln(w, "notes: (none)")
		return
	}
	for _, n := range rep.Notes {
		fmt.Fprintf(w, "note: %s\n", n)
	}
}

func renderDelegationActivity(w io.Writer, a *sesskit.DelegationActivity) {
	if a == nil {
		return
	}
	fmt.Fprintf(w, "%s: %s\n", sesskit.DelegationActivityLabel(a.State), a.Reason)
	if a.Worker == nil {
		fmt.Fprintln(w, "worker: (none)")
	} else {
		parts := []string{a.Worker.Phase + ", process " + aliveWord(a.Worker.Alive)}
		if a.Worker.ActivityAgeS != nil {
			parts = append(parts, "activity "+delegationSpan(*a.Worker.ActivityAgeS)+" ago")
		} else {
			parts = append(parts, "activity unknown")
		}
		if a.Worker.LastTool != nil && !(a.State == sesskit.DelegationActive && a.Worker.ModelStep != nil) {
			parts = append(parts, "last tool "+a.Worker.LastTool.Name+" "+delegationSpan(a.Worker.LastTool.AgeS)+" ago")
		}
		if a.Worker.ModelStep != nil {
			parts = append(parts, "model step "+a.Worker.ModelStep.State+" "+delegationSpan(a.Worker.ModelStep.Seconds))
		} else {
			parts = append(parts, "no model step in flight")
		}
		fmt.Fprintf(w, "worker %s: %s\n", a.Worker.Hash, strings.Join(parts, "; "))
	}
	fmt.Fprintf(w, "descendants: %s live / %s total; messages 10m/60m: %s/%s; calls 60m: %s; gap 30m last/max: %s/%s\n",
		delegationCount(a.Live),
		intOrUnknown(a.Total),
		delegationCount(a.Messages10m),
		delegationCount(a.Messages60m),
		delegationCallMixLine(a.Calls60m),
		delegationGapLine(a.LastGap30mS, a),
		delegationGapLine(a.MaxGap30mS, a),
	)
}

func modelStepLine(step *sessionStatusModelStep) string {
	if step == nil {
		return "(none in flight)"
	}
	age := sesskit.FormatDurationShort(time.Duration(step.Seconds) * time.Second)
	switch step.State {
	case "tool_input":
		return fmt.Sprintf("streaming the arguments of tool call %s, step started %s ago", step.Tool, age)
	case "writing":
		return fmt.Sprintf("writing the answer for %s (%d chars so far)", age, step.TextChars)
	case "reasoning":
		if step.TextChars > 0 {
			return fmt.Sprintf("reasoning for %s (%d reasoning chars, after %d text chars)", age, step.ReasoningChars, step.TextChars)
		}
		return fmt.Sprintf("reasoning for %s (%d reasoning chars, no answer or tool call yet)", age, step.ReasoningChars)
	case "interrupted":
		return fmt.Sprintf("interrupted %s ago (unfinished assistant record; process is not alive)", age)
	case "unknown":
		return fmt.Sprintf("unknown for %s (unfinished assistant record; process liveness unavailable)", age)
	default:
		return fmt.Sprintf("waiting for the first output for %s", age)
	}
}
