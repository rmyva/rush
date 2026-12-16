package sessview

// The `sessions show` subcommand: detailed single-session inspection in
// text or JSON, with optional message thread and sub-agent transcripts.

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
)

var sessionsShowCmd = &cobra.Command{
	Use:   "show <id>",
	Short: "Inspect a single session in detail",
	Long: `Show detailed information about a session including its title, models,
tokens, cost, and optionally all messages.

The default output is human-readable text; use --json for structured format
suitable for parsing. Combine with --with-messages to include the message
thread and system prompt. Use --full with --with-messages to see complete
message content (default truncates to 200 chars per message).

The last run's ended_reason (its exit_reason: the model's finish, "error" or
"canceled") and the --max-cost/--max-tokens/--timeout budget it was started
with are shown when recorded ("Ended:", the budget beside the cost, JSON
ended_reason / budget_*).`,
	Args: cobra.ExactArgs(1),
	Example: `
# Human-readable inspection
rush sessions show myid-123

# Full session data with all messages
rush sessions show myid-123 --with-messages

# Machine-readable format for scripts
rush sessions show myid-123 --json

# See everything including full message content
rush sessions show myid-123 --with-messages --full --json
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		return sessionsShowCmdRun(cmd, args, cmdkit.SetupApp)
	},
}

var sessionsShowFlagsOnce sync.Once

// NewSessionsShowCmd returns a fresh `sessions show` command bound to the
// given app setup (DeepFreshCmd keeps per-invocation flag state isolated).
func NewSessionsShowCmd(setup func(*cobra.Command) (*app.App, error)) *cobra.Command {
	sessionsShowFlagsOnce.Do(func() {
		sessionsShowCmd.Flags().Bool("json", false, "Emit structured JSON instead of text")
		sessionsShowCmd.Flags().Bool("with-messages", false, "Include all messages in the output")
		sessionsShowCmd.Flags().Bool("full", false, "Show full message content (implies --with-messages)")
		sessionsShowCmd.Flags().Bool("with-subagents", false, "Also render each sub-agent delegation's transcript as a demarcated block (implies --with-messages; text output)")
	})
	cmd := cmdkit.DeepFreshCmd(sessionsShowCmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return sessionsShowCmdRun(cmd, args, setup)
	}
	return cmd
}

func sessionsShowCmdRun(cmd *cobra.Command, args []string, setup func(*cobra.Command) (*app.App, error)) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	withMessages, _ := cmd.Flags().GetBool("with-messages")
	full, _ := cmd.Flags().GetBool("full")
	withSubagents, _ := cmd.Flags().GetBool("with-subagents")
	if full {
		withMessages = true
	}
	// --with-subagents renders child delegation transcripts, which only makes
	// sense alongside the parent's own message thread; imply --with-messages so
	// `show <id> --with-subagents` on its own does the obviously-intended thing.
	if withSubagents {
		withMessages = true
	}

	a, err := setup(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	sess, err := cmdkit.ResolveSessionID(cmd.Context(), a.Sessions, args[0])
	if err != nil {
		return err
	}

	type msgItem struct {
		ID           string `json:"id"`
		Role         string `json:"role"`
		Preview      string `json:"preview"`
		FinishReason string `json:"finish_reason,omitempty"`
		// Retried mirrors printMessage's ndjson field: a finish_reason="error"
		// row that was followed by more messages was transiently retried, not
		// a terminal death. Separate boolean so consumers keep the raw enum.
		Retried bool `json:"retried,omitempty"`
	}

	type sessionShowOutput struct {
		ID       string `json:"id"`
		Hash     string `json:"hash"`
		Title    string `json:"title"`
		Purpose  string `json:"purpose,omitempty"` // first user prompt excerpt
		ParentID string `json:"parent_id,omitempty"`
		Provider string `json:"provider,omitempty"`
		Model    string `json:"model,omitempty"`
		Effort   string `json:"effort,omitempty"`
		// FastProvider/FastModel/FastEffort and Worker*/Reviewer* mirror
		// Provider/Model/Effort above for the other three role slots.
		// Empty means "not set on this session" (inherits the config
		// default) — same convention as the smart slot's own empty fields.
		FastProvider     string  `json:"fast_provider,omitempty"`
		FastModel        string  `json:"fast_model,omitempty"`
		FastEffort       string  `json:"fast_effort,omitempty"`
		WorkerProvider   string  `json:"worker_provider,omitempty"`
		WorkerModel      string  `json:"worker_model,omitempty"`
		WorkerEffort     string  `json:"worker_effort,omitempty"`
		ReviewerProvider string  `json:"reviewer_provider,omitempty"`
		ReviewerModel    string  `json:"reviewer_model,omitempty"`
		ReviewerEffort   string  `json:"reviewer_effort,omitempty"`
		CreatedAt        int64   `json:"created_at"`
		UpdatedAt        int64   `json:"updated_at"`
		MessageCount     int64   `json:"message_count"`
		PromptTokens     int64   `json:"prompt_tokens"`
		CompletionTokens int64   `json:"completion_tokens"`
		CostUSD          float64 `json:"cost_usd"`
		OwnCostUSD       float64 `json:"own_cost_usd"`
		// WorkspaceRoot/GitBranch are the WS-1 audit fields (#1142 step C): the
		// canonical checkout root this session is bound to and the branch it was
		// on at creation. Empty for legacy (pre-binding) rows. Additive to the
		// JSON shape.
		WorkspaceRoot    string  `json:"workspace_root"`
		GitBranch        string  `json:"git_branch"`
		EndedReason      string  `json:"ended_reason,omitempty"`
		BudgetMaxCost    float64 `json:"budget_max_cost,omitempty"`
		BudgetMaxTokens  int64   `json:"budget_max_tokens,omitempty"`
		BudgetTimeoutSec int64   `json:"budget_timeout_sec,omitempty"`
		// SubAgentActivity, when non-empty, describes an in-flight sub-agent
		// delegation whose activity is fresher than this session's own —
		// e.g. "assistant activity 3s ago (session abc12345)". Computed from
		// the shared call-tree walk (sessions_activity.go).
		SubAgentActivity string `json:"sub_agent_activity,omitempty"`
		// BatchTasksTotal/BatchTasksRunning are this session's batch work
		// counts (total = every task node, running = active tasks). Both are
		// 0/0, and omitted from JSON, when the session owns no batch work.
		BatchTasksTotal   int       `json:"batch_tasks_total,omitempty"`
		BatchTasksRunning int       `json:"batch_tasks_running,omitempty"`
		BatchRoots        int       `json:"batch_roots,omitempty"`
		BatchDebt         int64     `json:"batch_debt,omitempty"`
		BatchStatus       string    `json:"batch_status,omitempty"` // live | unknown
		SystemPrompt      string    `json:"system_prompt,omitempty"`
		Messages          []msgItem `json:"messages,omitempty"`
	}

	// Fetch the first user message as "purpose".
	var purpose string
	messages, msgErr := a.Messages.List(cmd.Context(), sess.ID)
	if msgErr == nil {
		for _, msg := range messages {
			if msg.Role == message.User {
				// #450 TODOAPPEND: turn-start todo snapshots are user-role
				// notice rows, not the operator's prompt -- never title the
				// session's purpose after one.
				if msg.NoticeKind != "" {
					continue
				}
				for _, part := range msg.Parts {
					if tc, ok := part.(message.TextContent); ok && tc.Text != "" {
						purpose = cliout.Truncate(tc.Text, 120)
						break
					}
				}
				break
			}
		}
	}

	output := sessionShowOutput{
		ID:               sess.ID,
		Hash:             session.HashID(sess.ID),
		Title:            sess.Title,
		Purpose:          purpose,
		ParentID:         sess.ParentSessionID,
		Provider:         sess.SmartModelProvider,
		Model:            sess.SmartModelID,
		Effort:           sess.SmartModelReasoningEffort,
		FastProvider:     sess.FastModelProvider,
		FastModel:        sess.FastModelID,
		FastEffort:       sess.FastModelReasoningEffort,
		WorkerProvider:   sess.WorkerModelProvider,
		WorkerModel:      sess.WorkerModelID,
		WorkerEffort:     sess.WorkerModelReasoningEffort,
		ReviewerProvider: sess.ReviewerModelProvider,
		ReviewerModel:    sess.ReviewerModelID,
		ReviewerEffort:   sess.ReviewerModelReasoningEffort,
		CreatedAt:        sess.CreatedAt,
		UpdatedAt:        sess.UpdatedAt,
		MessageCount:     sess.MessageCount,
		PromptTokens:     sess.PromptTokens,
		CompletionTokens: sess.CompletionTokens,
		// #1130: cost_usd = subtree budget; OwnCostUSD = the node's own ledger.
		CostUSD:    sesskit.SessionBudget(cmd.Context(), a.Sessions, sess),
		OwnCostUSD: sess.OwnCost,
		// WS-1 audit fields (#1142 step C).
		WorkspaceRoot:    sess.WorkspaceRoot,
		GitBranch:        sess.GitBranch,
		EndedReason:      sess.EndedReason,
		BudgetMaxCost:    sess.BudgetMaxCost,
		BudgetMaxTokens:  sess.BudgetMaxTokens,
		BudgetTimeoutSec: sess.BudgetTimeoutSec,
		SystemPrompt:     sess.SystemPrompt,
	}

	// Sub-agent pulse: surface an in-flight delegation's own last activity
	// so `sessions show` on a session that's blocked waiting on a sub-agent
	// isn't misread as idle. Baseline = the session's own updated_at; the
	// note only appears when a descendant sub-agent session is fresher.
	output.SubAgentActivity = sesskit.SubAgentActivityNote(cmd.Context(), a, sess.ID, sess.UpdatedAt, time.Now())

	// Batch facts and counts: this session's OWN roots only --
	// `sessions jobs <id>` is the place for the full delegation-tree view,
	// this is just a summary line, not a second listing surface.
	batchFacts := sesskit.BatchRuntimeFacts(cmd.Context(), a, a.Config().Options.DataDirectory, []string{sess.ID})[sess.ID]
	output.BatchTasksTotal = batchFacts.Tasks.Pending + batchFacts.Tasks.Starting + batchFacts.Tasks.Active + batchFacts.Tasks.Completed + batchFacts.Tasks.Failed + batchFacts.Tasks.Cancelled + batchFacts.Tasks.TimedOut + batchFacts.Tasks.Interrupted + batchFacts.Tasks.Skipped
	output.BatchTasksRunning = batchFacts.Tasks.Active
	output.BatchRoots = len(batchFacts.Roots)
	output.BatchDebt = batchFacts.Debt
	switch {
	case batchFacts.Unknown:
		output.BatchStatus = "unknown"
	case len(batchFacts.Roots) > 0:
		output.BatchStatus = "live"
	}

	if withMessages {
		if msgErr != nil {
			return fmt.Errorf("failed to list messages: %w", msgErr)
		}

		output.Messages = make([]msgItem, len(messages))
		for i, msg := range messages {
			preview := ""
			if full {
				for _, part := range msg.Parts {
					if tc, ok := part.(message.TextContent); ok {
						preview = tc.Text
						break
					}
				}
			} else {
				for _, part := range msg.Parts {
					if tc, ok := part.(message.TextContent); ok {
						preview = cliout.Truncate(tc.Text, 200)
						break
					}
				}
			}

			finishReason := ""
			retried := false
			if f := msg.FinishPart(); f != nil {
				finishReason = string(f.Reason)
				// A followed-by-later error row is a transient, auto-retried
				// failure — the session went on. messages is the full list in
				// order, so any row but the last has a later message.
				retried = f.Reason == message.FinishReasonError && i < len(messages)-1
			}

			output.Messages[i] = msgItem{
				ID:           msg.ID,
				Role:         string(msg.Role),
				Preview:      preview,
				FinishReason: finishReason,
				Retried:      retried,
			}
		}
	}

	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		return enc.Encode(output)
	}

	fmt.Printf("ID:           %s\n", output.ID)
	fmt.Printf("Hash:         %s\n", cliout.Short(output.Hash))
	fmt.Printf("Title:        %s\n", output.Title)
	if output.ParentID != "" {
		fmt.Printf("Parent:       %s\n", output.ParentID)
	} else {
		fmt.Printf("Parent:       -\n")
	}
	if output.Provider != "" || output.Model != "" {
		fmt.Printf("Provider:     %s\n", output.Provider+"/"+output.Model)
		if output.Effort != "" {
			fmt.Printf("Effort:       %s\n", output.Effort)
		}
	}
	// Fast/worker/reviewer are optional per-session overrides — print a line
	// only for slots that actually have one, so a session that only ever
	// used the smart default doesn't grow three empty lines.
	printRoleLine := func(label, provider, model, effort string) {
		if provider == "" && model == "" {
			return
		}
		line := fmt.Sprintf("%s%s/%s", label, provider, model)
		if effort != "" {
			line += fmt.Sprintf(" (%s)", effort)
		}
		fmt.Println(line)
	}
	printRoleLine("Fast:         ", output.FastProvider, output.FastModel, output.FastEffort)
	printRoleLine("Worker:       ", output.WorkerProvider, output.WorkerModel, output.WorkerEffort)
	printRoleLine("Reviewer:     ", output.ReviewerProvider, output.ReviewerModel, output.ReviewerEffort)
	fmt.Printf("Created:      %s\n", time.Unix(output.CreatedAt, 0).Format(time.RFC3339))
	fmt.Printf("Updated:      %s\n", time.Unix(output.UpdatedAt, 0).Format(time.RFC3339))
	fmt.Printf("Messages:     %d\n", output.MessageCount)
	fmt.Printf("Tokens:       %d prompt, %d completion\n", output.PromptTokens, output.CompletionTokens)
	costLine := fmt.Sprintf("$%.6f USD", output.CostUSD)
	if output.BudgetMaxCost > 0 {
		pct := output.CostUSD / output.BudgetMaxCost * 100
		costLine += fmt.Sprintf(" / $%.2f budget (%.0f%%)", output.BudgetMaxCost, pct)
	}
	fmt.Printf("Cost:         %s\n", costLine)
	if output.BudgetMaxTokens > 0 {
		totalTokens := output.PromptTokens + output.CompletionTokens
		pct := float64(totalTokens) / float64(output.BudgetMaxTokens) * 100
		fmt.Printf("Token budget: %d / %d (%.0f%%)\n", totalTokens, output.BudgetMaxTokens, pct)
	}
	if output.BudgetTimeoutSec > 0 {
		fmt.Printf("Timeout:      %s\n", sesskit.FormatDurationShort(time.Duration(output.BudgetTimeoutSec)*time.Second))
	}
	if output.EndedReason != "" {
		fmt.Printf("Ended:        %s\n", output.EndedReason)
	}
	if output.SubAgentActivity != "" {
		fmt.Printf("Delegating:   %s\n", output.SubAgentActivity)
	}
	// Conservative batch line -- never silent about an incomplete read.
	for _, r := range batchFacts.Roots {
		state := r.State
		if r.Unknown {
			state = "unknown"
		}
		fmt.Printf("Batch root:   %s tool call %s: %s", cliout.Short(r.RootID), r.ToolCallID, state)
		if r.AwaitingTermination {
			fmt.Print(" (stopped but awaiting termination)")
		}
		if r.AwaitingAnswer {
			fmt.Print(" (awaiting answer)")
		}
		fmt.Println()
	}
	// Any incomplete component read (live tree or history snapshot or
	// bound-notice check) must surface, alongside (not instead of) the
	// root lines: a root line shows its own state; this line flags the
	// aggregate read was incomplete.
	if batchFacts.Unknown {
		fmt.Println("Batch:        unknown (incomplete read)")
	}
	if batchFacts.HasQuestion {
		fmt.Println("Batch:        a held batch question is awaiting an answer")
	}
	if output.BatchTasksTotal > 0 {
		fmt.Printf("Batch tasks:  %d total, %d running (see `sessions jobs %s`)\n", output.BatchTasksTotal, output.BatchTasksRunning, sess.ID)
	}
	if output.Purpose != "" {
		fmt.Printf("Purpose:      %s\n", output.Purpose)
	}
	fmt.Println()
	fmt.Println("System prompt:")
	if output.SystemPrompt == "" {
		fmt.Println("  (none)")
	} else {
		lines := strings.Split(strings.TrimSpace(output.SystemPrompt), "\n")
		if len(lines) > 5 {
			for _, line := range lines[:5] {
				fmt.Printf("  %s\n", line)
			}
			fmt.Printf("  ... (%d more lines; use --with-messages for full)\n", len(lines)-5)
		} else {
			for _, line := range lines {
				fmt.Printf("  %s\n", line)
			}
		}
	}

	if output.Messages != nil {
		fmt.Println()
		fmt.Println("Messages:")
		for i, msg := range output.Messages {
			fmt.Printf("  %d. [%s] %s\n", i+1, msg.Role, cliout.Truncate(msg.Preview, 60))
			if msg.FinishReason != "" {
				fmt.Printf("     (finished: %s)\n", finishReasonLabel(message.FinishReason(msg.FinishReason), msg.Retried))
			}
		}
	}

	// Opt-in (--with-subagents): after the parent's message summary, render
	// each sub-agent delegation's full transcript as a demarcated, indented
	// block. Default-hidden: without the flag, `show` never prints a child
	// session's message content (only the one-line pulse note above).
	if withSubagents {
		fmt.Println()
		fmt.Println("Sub-agent delegations:")
		PrintSubAgentTranscripts(cmd.Context(), os.Stdout, a, sess.ID, "text", time.Now())
	}

	return nil
}
