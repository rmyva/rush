package apiruns

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/client/apiclient"
	apisessions "github.com/PHPCraftdream/rush/internal/serve/cmd/admin/serverctl/api/sessions"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/spf13/cobra"
)

const apiBatchWaitNote = " A node held on a question stops the wait with exit code 6: answer it with rush api batch answer and wait again."

func NewAPITaskCmd() *cobra.Command {
	var resume string
	var taskTimeout time.Duration
	var noWait bool
	cmd := &cobra.Command{Use: `task "prompt"`, Short: "Run one prompt as a remote batch task", Long: "Submit one prompt as a one-item batch through POST /tasks and wait for its output by default; --no-wait returns after acceptance (plain mode prints the batch root id, --json prints the accepted object). --resume continues an earlier child session of your own batches. This is the work route of batch-bound tokens." + apiBatchWaitNote + apisessions.APILeafHelp, Example: `rush api task "Summarise the open TODOs"
rush api task --resume 4f2a9c "and now fix the first one" --no-wait`, Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		if taskTimeout < 0 {
			return apisessions.APIConfigurationError(errors.New("--task-timeout must not be negative"))
		}
		return apiBatchSubmitAndReport(cmd, noWait, func(ctx context.Context, client *apiclient.Client) (apiclient.BatchAccepted, error) {
			return client.CreateTask(ctx, apiclient.TaskRequest{Prompt: args[0], ResumeSessionID: resume, TimeoutSeconds: int(taskTimeout / time.Second)}, "")
		})
	}}
	cmd.Flags().StringVar(&resume, "resume", "", "Continue this child session of your own batches")
	cmd.Flags().DurationVar(&taskTimeout, "task-timeout", 0, "Per-task time limit (0 = server default, capped by the server)")
	cmd.Flags().BoolVar(&noWait, "no-wait", false, "Return after acceptance: print the root id, or the accepted object with --json")
	return cmd
}

func NewAPIBatchCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "batch", Short: "Submit and follow remote batches", Long: "Submit a batch in the external batch schema of rush batch run, follow it, read node output, stop it and answer held questions." + apisessions.APILeafHelp, Example: "rush api batch run spec.json --no-wait", Args: cobra.NoArgs}
	cmd.AddCommand(newAPIBatchRunCmd(), newAPIBatchShowCmd(), newAPIBatchWaitCmd(), newAPIBatchStopCmd(), newAPIBatchOutputCmd(), newAPIBatchAnswerCmd())
	return cmd
}

func newAPIBatchRunCmd() *cobra.Command {
	var noWait bool
	cmd := &cobra.Command{Use: "run [FILE]", Short: "Submit a batch spec", Long: "Read a batch spec (JSON, the external schema of rush batch run) from FILE, or from standard input when FILE is omitted or -, submit it through POST /batches and wait for it by default; --no-wait returns after acceptance (plain mode prints the batch root id, --json prints the accepted object)." + apiBatchWaitNote + apisessions.APILeafHelp, Example: "rush api batch run spec.json\ncat spec.json | rush api batch run --no-wait", Args: cobra.MaximumNArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		spec, err := readAPIBatchSpec(cmd, args)
		if err != nil {
			return err
		}
		return apiBatchSubmitAndReport(cmd, noWait, func(ctx context.Context, client *apiclient.Client) (apiclient.BatchAccepted, error) {
			return client.CreateBatch(ctx, spec, "")
		})
	}}
	cmd.Flags().BoolVar(&noWait, "no-wait", false, "Return after acceptance: print the root id, or the accepted object with --json")
	return cmd
}

func readAPIBatchSpec(cmd *cobra.Command, args []string) ([]byte, error) {
	reader := cmd.InOrStdin()
	if len(args) == 1 && args[0] != "-" {
		file, err := os.Open(args[0])
		if err != nil {
			return nil, apisessions.APIConfigurationError(fmt.Errorf("open batch spec: %w", err))
		}
		defer file.Close()
		reader = file
	}
	spec, err := io.ReadAll(io.LimitReader(reader, 1<<20+1))
	if err != nil {
		return nil, apisessions.APIConfigurationError(fmt.Errorf("read batch spec: %w", err))
	}
	if len(spec) > 1<<20 {
		return nil, apisessions.APIConfigurationError(errors.New("batch spec is larger than 1 MiB"))
	}
	if strings.TrimSpace(string(spec)) == "" {
		return nil, apisessions.APIConfigurationError(errors.New("batch spec is empty"))
	}
	return spec, nil
}

// apiBatchSubmitAndReport submits, then (unless noWait) waits and prints the
// task output. Ctrl+C stops the batch it submitted and exits 130.
func apiBatchSubmitAndReport(cmd *cobra.Command, noWait bool, submit func(context.Context, *apiclient.Client) (apiclient.BatchAccepted, error)) error {
	ctx, cancel, err := apisessions.APICommandContext(cmd, 0)
	if err != nil {
		return err
	}
	defer cancel()
	client, err := apisessions.NewAPIClient(cmd)
	if err != nil {
		return err
	}
	ctx, stop, interrupted := APISignalContext(ctx)
	defer stop()
	accepted, err := submit(ctx, client)
	if err != nil {
		return apisessions.APIClientError(err)
	}
	if noWait {
		if apisessions.APIJSON(cmd) {
			return apisessions.PrintAPIJSON(cmd, accepted)
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), accepted.RootID)
		return err
	}
	return apiBatchWaitAndReport(cmd, ctx, client, accepted.RootID, interrupted, true)
}

// stopOnInterrupt is true for a batch this invocation submitted; a plain wait
// leaves the remote batch running.
func apiBatchWaitAndReport(cmd *cobra.Command, ctx context.Context, client *apiclient.Client, root string, interrupted func() bool, stopOnInterrupt bool) error {
	batch, err := client.WaitBatch(ctx, root)
	if err != nil {
		if interrupted() {
			if stopOnInterrupt {
				apiStopRemoteBatch(cmd, client, root)
			}
			return apisessions.InterruptedAPIError()
		}
		var paused *apiclient.BatchPausedError
		if errors.As(err, &paused) {
			apiPrintBatchQuestionHint(cmd, root, paused.Batch)
			return cliout.NewExitCodeError(6, err)
		}
		var failed *apiclient.BatchFailedError
		if errors.As(err, &failed) {
			if apisessions.APIJSON(cmd) {
				_ = apisessions.PrintAPIJSON(cmd, failed.Batch)
			} else {
				apiPrintBatchFailure(cmd, failed.Batch)
			}
			return cliout.NewExitCodeError(1, err)
		}
		return apisessions.APIClientError(err)
	}
	if apisessions.APIJSON(cmd) {
		return apisessions.PrintAPIJSON(cmd, batch)
	}
	return apiPrintBatchOutputs(cmd, batch, "")
}

// apiStopRemoteBatch asks the server to stop a root this invocation submitted,
// on a fresh short context because the command context is already cancelled.
func apiStopRemoteBatch(cmd *cobra.Command, client *apiclient.Client, root string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.StopBatch(ctx, root, ""); err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "remote stop unconfirmed for batch %s: %v\n", root, err)
	}
}

func apiPrintBatchQuestionHint(cmd *cobra.Command, root string, batch *apiclient.Batch) {
	for _, node := range batch.HeldQuestions() {
		fmt.Fprintf(cmd.ErrOrStderr(), "question pending on node %s: %s\n", node.ID, node.Question)
		identity := ""
		if node.Token != "" {
			identity = fmt.Sprintf(" --token %s --sequence %s --route-revision %s", node.Token, node.Sequence, node.RouteRevision)
		}
		fmt.Fprintf(cmd.ErrOrStderr(), "answer with: rush api batch answer %s %s \"<text>\"%s\n", root, node.ID, identity)
	}
}

func apiPrintBatchFailure(cmd *cobra.Command, batch *apiclient.Batch) {
	fmt.Fprintf(cmd.ErrOrStderr(), "batch %s %s\n", batch.RootID, batch.State)
	for _, node := range batch.Nodes {
		if node.Kind == "task" && node.State != "completed" {
			fmt.Fprintf(cmd.ErrOrStderr(), "  node %s %s %s %s\n", node.ID, node.State, node.OutcomeCode, node.OutcomeSummary)
		}
	}
}

// apiBatchTaskNodes returns the task nodes in execution order, optionally one node.
func apiBatchTaskNodes(batch *apiclient.Batch, only string) []apiclient.BatchNode {
	var tasks []apiclient.BatchNode
	for _, node := range batch.Nodes {
		if node.Kind == "task" && (only == "" || node.ID == only) {
			tasks = append(tasks, node)
		}
	}
	sort.SliceStable(tasks, func(i, j int) bool { return tasks[i].Ordinal < tasks[j].Ordinal })
	return tasks
}

// apiPrintBatchOutputs prints each task node's output; a single node prints bare.
func apiPrintBatchOutputs(cmd *cobra.Command, batch *apiclient.Batch, only string) error {
	tasks := apiBatchTaskNodes(batch, only)
	if only != "" && len(tasks) == 0 {
		return cliout.NewExitCodeError(4, fmt.Errorf("node %s not found in batch %s", only, batch.RootID))
	}
	for _, node := range tasks {
		status := node.OutputStatus
		if status == "" {
			if node.OutputExpired {
				status = "expired"
			} else {
				status = "available" // legacy servers omitted output_status
			}
		}
		if status != "available" {
			fmt.Fprintf(cmd.ErrOrStderr(), "output of node %s is %s (outcome: %s %s)\n", node.ID, strings.ReplaceAll(status, "_", " "), node.OutcomeCode, node.OutcomeSummary)
			continue
		}
		if len(tasks) > 1 {
			fmt.Fprintf(cmd.OutOrStdout(), "== %s ==\n", node.ID)
		}
		// Non-empty output keeps its legacy shape (trailing newlines trimmed, one
		// newline written, so headers of several nodes stay on their own lines);
		// a known-empty output prints nothing.
		if node.Output != nil && *node.Output != "" {
			if _, err := fmt.Fprintln(cmd.OutOrStdout(), strings.TrimRight(*node.Output, "\n")); err != nil {
				return err
			}
		}
	}
	return nil
}

func newAPIBatchShowCmd() *cobra.Command {
	return &cobra.Command{Use: "show ROOT", Short: "Show a batch and its nodes", Long: "Print the batch state and its nodes: kind, state, tool, child session and whether a node waits on a question. --json prints the batch object." + apisessions.APILeafHelp, Example: "rush api batch show 8d409841", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		return apisessions.APIWithClient(cmd, func(c *apiclient.Client, ctx context.Context) error {
			batch, err := c.GetBatch(ctx, args[0])
			if err != nil {
				return apisessions.APIClientError(err)
			}
			if apisessions.APIJSON(cmd) {
				return apisessions.PrintAPIJSON(cmd, batch)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "batch %s %s\n", batch.RootID, batch.State)
			columns := []string{"id", "kind", "state", "tool", "child_session_id", "awaiting_answer"}
			if slices.ContainsFunc(batch.Nodes, func(n apiclient.BatchNode) bool { return n.MatrixRow > 0 }) {
				columns = append(columns, "item_id")
			}
			return apisessions.PrintAPIItems(cmd, apiBatchNodeRows(batch), columns)
		})
	}}
}

func apiBatchNodeRows(batch *apiclient.Batch) []apiclient.BatchNode {
	rows := append([]apiclient.BatchNode(nil), batch.Nodes...)
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Ordinal < rows[j].Ordinal })
	for i := range rows {
		if rows[i].Tolerated {
			rows[i].State += " (failed, tolerated)"
		}
		if rows[i].MatrixRow > 0 { // Rows share item_id: name the row and its values.
			rows[i].ItemID = fmt.Sprintf("%s#%d %s", rows[i].ItemID, rows[i].MatrixRow, rows[i].MatrixValues)
		}
	}
	return rows
}

func newAPIBatchWaitCmd() *cobra.Command {
	return &cobra.Command{Use: "wait ROOT", Short: "Wait for a batch to finish", Long: "Poll a batch until it is terminal and print the task output; exit code 1 when it did not complete. Ctrl+C stops waiting and the remote batch is left running." + apiBatchWaitNote + apisessions.APILeafHelp, Example: "rush api batch wait 8d409841", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		ctx, cancel, err := apisessions.APICommandContext(cmd, 0)
		if err != nil {
			return err
		}
		defer cancel()
		client, err := apisessions.NewAPIClient(cmd)
		if err != nil {
			return err
		}
		ctx, stop, interrupted := APISignalContext(ctx)
		defer stop()
		return apiBatchWaitAndReport(cmd, ctx, client, args[0], interrupted, false)
	}}
}

func newAPIBatchStopCmd() *cobra.Command {
	return &cobra.Command{Use: "stop ROOT [NODE]", Short: "Stop a batch or one node", Long: "Ask the server to stop the whole batch, or one node of it. The stop is queued; poll with rush api batch show." + apisessions.APILeafHelp, Example: "rush api batch stop 8d409841\nrush api batch stop 8d409841 8d409841.1", Args: cobra.RangeArgs(1, 2), RunE: func(cmd *cobra.Command, args []string) error {
		return apisessions.APIWithClient(cmd, func(c *apiclient.Client, ctx context.Context) error {
			node := ""
			if len(args) == 2 {
				node = args[1]
			}
			accepted, err := c.StopBatch(ctx, args[0], node)
			if err != nil {
				return apisessions.APIClientError(err)
			}
			if apisessions.APIJSON(cmd) {
				return apisessions.PrintAPIJSON(cmd, accepted)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "stop %s\n", accepted.State)
			return err
		})
	}}
}

func newAPIBatchOutputCmd() *cobra.Command {
	return &cobra.Command{Use: "output ROOT [NODE]", Short: "Print the output of a batch's task nodes", Long: "Print task output only when status is available (the payload with trailing newlines trimmed and one newline written; nothing for a known-empty output of a single node, only its header line with several nodes; the wire and --json carry the text unchanged, bytes that are not valid UTF-8 being replaced). Other nodes are reported on standard error as expired, unavailable, not started or running; these states are distinct and do not fail the command. --json returns each node's output_status." + apisessions.APILeafHelp, Example: "rush api batch output 8d409841", Args: cobra.RangeArgs(1, 2), RunE: func(cmd *cobra.Command, args []string) error {
		return apisessions.APIWithClient(cmd, func(c *apiclient.Client, ctx context.Context) error {
			batch, err := c.GetBatch(ctx, args[0])
			if err != nil {
				return apisessions.APIClientError(err)
			}
			node := ""
			if len(args) == 2 {
				node = args[1]
			}
			if apisessions.APIJSON(cmd) {
				return apisessions.PrintAPIJSON(cmd, apiBatchTaskNodes(batch, node))
			}
			return apiPrintBatchOutputs(cmd, batch, node)
		})
	}}
}

// apiBatchAnswerWait is how long the exact route is asked to wait for the
// delivery; it stays below the client's response-header timeout.
const apiBatchAnswerWait = 20

func newAPIBatchAnswerCmd() *cobra.Command {
	var ref apiclient.BatchAnswerExactRef
	cmd := &cobra.Command{Use: `answer ROOT NODE "text"`, Short: "Answer a question a node is held on", Long: "Deliver an answer to the node's existing execution; it continues the same run. A question the server stores is named by --token, --sequence and --route-revision (all three, as `rush api batch show ROOT --json` reports them on the node): the answer goes to exactly that question, so a late answer cannot reach a newer one of the same node, and without them the server refuses (exit 2). A question held in the running turn (asked by a sub-agent of a task) shows no identity: give none. It prints \"answered NODE\" once the node has consumed the answer; --json reports the server's delivered value. Exit code 4 when the batch or node is unknown, 1 when the node has no current question, 7 when the question is stale or conflicting, 8 when the server cannot take the answer or can never deliver it." + apisessions.APILeafHelp, Example: "rush api batch answer 8d409841 8d409841.1 \"8080\" --token 1 --sequence 1 --route-revision 2\nrush api batch answer 8d409841 8d409841.1 \"yes, use the staging database\"", Args: cobra.ExactArgs(3), RunE: func(cmd *cobra.Command, args []string) error {
		given := 0
		for _, value := range []string{ref.Token, ref.Sequence, ref.RouteRevision} {
			if value != "" {
				given++
			}
		}
		if given != 0 && given != 3 {
			return apisessions.APIConfigurationError(errors.New("--token, --sequence and --route-revision go together: give all three or none"))
		}
		return apisessions.APIWithClient(cmd, func(c *apiclient.Client, ctx context.Context) error {
			answer := apiclient.BatchTextAnswer{NodeID: args[1]}
			if given == 3 {
				receipt, err := c.AnswerBatchQuestionExact(ctx, args[0], args[1], ref, args[2], apiclient.WithBatchAnswerWait(apiBatchAnswerWait))
				if err != nil {
					return apiBatchAnswerError(args[0], err)
				}
				answer.Delivered, answer.Detail = receipt.Delivered, receipt.Detail
			} else {
				reply, err := c.AnswerBatchQuestion(ctx, args[0], args[1], args[2])
				if err != nil {
					return apiBatchAnswerError(args[0], err)
				}
				answer.Delivered, answer.Detail = reply.Delivered, reply.Detail
			}
			if apisessions.APIJSON(cmd) {
				if err := apisessions.PrintAPIJSON(cmd, answer); err != nil {
					return err
				}
			}
			if answer.Detail != "" { // it will never be delivered
				return cliout.NewExitCodeError(8, fmt.Errorf("%s: %s", args[1], answer.Detail))
			}
			if apisessions.APIJSON(cmd) {
				return nil
			}
			line := "answered " + args[1]
			if !answer.Delivered {
				line = "answer to " + args[1] + " saved, not delivered yet"
			}
			_, err := fmt.Fprintln(cmd.OutOrStdout(), line)
			return err
		})
	}}
	cmd.Flags().StringVar(&ref.Token, "token", "", "Token of the question (with --sequence and --route-revision)")
	cmd.Flags().StringVar(&ref.Sequence, "sequence", "", "Sequence of the question")
	cmd.Flags().StringVar(&ref.RouteRevision, "route-revision", "", "Route revision of the question")
	return cmd
}

// apiBatchAnswerError adds the codes of the local batch answer: 7 for a stale
// or conflicting question, 8 when the answer cannot be taken. A missing
// question identity (428) is a usage error.
func apiBatchAnswerError(root string, err error) error {
	var apiErr *apiclient.APIError
	if errors.As(err, &apiErr) {
		switch {
		case apiErr.Status == http.StatusPreconditionRequired:
			return apisessions.APIConfigurationError(fmt.Errorf("%w: give --token, --sequence and --route-revision of the question, as `rush api batch show %s --json` reports them on the node", err, root))
		case apiErr.Status == http.StatusServiceUnavailable, apiErr.Detail == apiclient.BatchAnswerLostDetail:
			return cliout.NewExitCodeError(8, err)
		case apiErr.Status == http.StatusConflict && apiErr.Detail != apiclient.BatchNoQuestionDetail:
			return cliout.NewExitCodeError(7, err)
		}
	}
	return apisessions.APIClientError(err)
}
