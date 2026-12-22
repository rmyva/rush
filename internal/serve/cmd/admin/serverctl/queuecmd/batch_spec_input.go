package queuecmd

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/kit/text/ktavcodec"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/queue"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/runopts"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/run/verifyrows"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/spf13/cobra"
)

func readBatchSpec(cmd *cobra.Command) ([]byte, error) {
	name, _ := cmd.Flags().GetString("spec")
	if name == "-" {
		return io.ReadAll(cmd.InOrStdin())
	}
	return os.ReadFile(name)
}

func looksLikeKtav(raw []byte) bool {
	// Only select Ktav when the entire stdin payload is not a valid JSON
	// document. Prefix-based guesses misclassify JSON comments/strings and
	// quoted object keys as Ktav, while valid JSON must remain JSON even if
	// its root later fails the batch schema.
	_, err := ktavcodec.ParseJSONLossless(raw)
	return err != nil
}

// startsWithJSONValue reports whether raw opens with one complete JSON value.
func startsWithJSONValue(raw []byte) bool {
	var v any
	return json.NewDecoder(bytes.NewReader(raw)).Decode(&v) == nil
}

func parseBatchSpec(cmd *cobra.Command) (jobbatch.Spec, error) {
	spec, _, _, err := parseBatchSpecWithDepthAndResumable(cmd)
	return spec, err
}

// batchSpecResumable is the tri-state of the root-level `resumable`
// declaration of a spec document: absent, explicitly false, or explicitly
// true. It is derived from the SAME canonical raw JSON bytes the strict
// parser consumed, and only AFTER that parser accepted the document: the
// strict walker already rejects duplicate, wrong-case, null, non-boolean
// and non-root (`invalid_placement`) spellings, so the second unmarshal
// below sees a document where root `resumable` is a clean boolean at most.
// Opaque `input` payloads are skipped without interpretation by the walker,
// so a `resumable` key nested inside a tool input never counts.
type batchSpecResumable int8

const (
	resumableAbsent batchSpecResumable = iota
	resumableDeclaredFalse
	resumableDeclaredTrue
)

// batchSpecResumableFromRaw reports presence and value of the root-level
// `resumable` key in canonical raw bytes. Call it only on bytes the strict
// parser has already accepted (add validates the wrapper through the same
// parser first, so a resumable key on the Add fragment wrapper — which the
// walker cannot distinguish from a run root — is detected here and refused
// by batchAdd before the wrapper is dropped).
func batchSpecResumableFromRaw(raw []byte) (batchSpecResumable, error) {
	var root struct {
		Resumable *bool `json:"resumable"`
	}
	if err := json.Unmarshal(raw, &root); err != nil {
		return resumableAbsent, err
	}
	if root.Resumable == nil {
		return resumableAbsent, nil
	}
	if *root.Resumable {
		return resumableDeclaredTrue, nil
	}
	return resumableDeclaredFalse, nil
}

// questionsProfile is the typed outcome of resolving the durable-questions
// intake profile from the (optional) --questions flag and the spec's
// root-level resumable declaration.
type questionsProfile int8

const (
	questionsProfileUnattended questionsProfile = iota
	questionsProfileDurable
)

// batchQuestionsError is the command-scoped typed refusal of the
// questions-profile intake checks. Exit code 2 (malformed input) by default;
// batchQuestionsExitUnavailable carries the durable-request refusal (exit 8).
// Stable reason strings, pattern batchAnswerError in batch_questions.go.
type batchQuestionsError struct {
	reason string
	code   int
}

// batchQuestionsExitUnavailable is the exit code of the durable-request
// capability refusal (unavailable); malformed input stays exit 2.
const batchQuestionsExitUnavailable = 8

func (e *batchQuestionsError) Error() string { return e.reason }

// ExitCode is honored by the production exit classifier (out.TokensExitCode).
// The zero code means the exit-2 malformed-input default.
func (e *batchQuestionsError) ExitCode() int {
	if e.code == 0 {
		return 2
	}
	return e.code
}

// resolveQuestionsProfile is the pure resolver: only the literal value
// "durable" is accepted when the flag is present (empty or unknown is a
// typed refusal). Flag omitted: absent or false declaration stays
// unattended, a true declaration requests the durable profile. Flag
// "durable": absent or true declaration is consistent and requests durable;
// a false declaration is a contradiction and is refused. Unspecified is
// never contradictory.
func resolveQuestionsProfile(flagValue string, flagChanged bool, decl batchSpecResumable) (questionsProfile, error) {
	if !flagChanged {
		if decl == resumableDeclaredTrue {
			return questionsProfileDurable, nil
		}
		return questionsProfileUnattended, nil
	}
	if flagValue != "durable" {
		return questionsProfileUnattended, &batchQuestionsError{
			reason: fmt.Sprintf("invalid_spec: invalid --questions value %q", flagValue),
		}
	}
	if decl == resumableDeclaredFalse {
		return questionsProfileUnattended, &batchQuestionsError{
			reason: "invalid_spec: resumable conflicts with --questions=durable",
		}
	}
	return questionsProfileDurable, nil
}

// resolveBatchQuestionsProfile wires the pure resolver into a command:
// commands without the --questions flag (validate) resolve nothing.
func resolveBatchQuestionsProfile(cmd *cobra.Command, decl batchSpecResumable) (bool, error) {
	f := cmd.Flags().Lookup("questions")
	if f == nil {
		return false, nil
	}
	profile, err := resolveQuestionsProfile(f.Value.String(), f.Changed, decl)
	if err != nil {
		return false, err
	}
	return profile == questionsProfileDurable, nil
}

// resolveBatchRunProfile is resolveBatchQuestionsProfile plus the refusal of
// exports_answer where no answer can arrive, before any App or store.
func resolveBatchRunProfile(cmd *cobra.Command, decl batchSpecResumable, spec jobbatch.Spec) (bool, error) {
	durable, err := resolveBatchQuestionsProfile(cmd, decl)
	if err == nil && !durable {
		err = jobbatch.RequireNoExportedAnswer(spec, "")
	}
	return durable, err
}

// decodeBatchSpecRaw reads the -f spec (file or stdin), selects JSON or
// Ktav by the shared encoding rules and returns canonical JSON bytes.
func decodeBatchSpecRaw(cmd *cobra.Command) ([]byte, error) {
	raw, err := readBatchSpec(cmd)
	if err != nil {
		return nil, err
	}
	format := "json"
	name, _ := cmd.Flags().GetString("spec")
	if name != "-" {
		if strings.EqualFold(filepath.Ext(name), ".ktav") {
			format = "ktav"
		}
	} else if looksLikeKtav(raw) {
		format = "ktav"
	}
	if format == "ktav" {
		tree, decodeErr := ktavcodec.DecodeKtav(raw)
		if decodeErr != nil {
			if name == "-" && startsWithJSONValue(raw) {
				// JSON followed by more input: the JSON diagnosis is the useful one.
				return nil, errors.New("trailing JSON value")
			}
			return nil, decodeErr
		}
		return ktavcodec.ToJSON(tree)
	}
	return raw, nil
}

func parseBatchSpecWithDepth(cmd *cobra.Command) (jobbatch.Spec, int, error) {
	spec, depth, _, err := parseBatchSpecWithDepthAndResumable(cmd)
	return spec, depth, err
}

// parseBatchSpecWithDepthAndResumable is parseBatchSpecWithDepth plus the
// tri-state root `resumable` declaration, extracted from the same canonical
// raw bytes after the strict logic parser has validated the document.
func parseBatchSpecWithDepthAndResumable(cmd *cobra.Command) (jobbatch.Spec, int, batchSpecResumable, error) {
	raw, err := decodeBatchSpecRaw(cmd)
	if err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	return parseBatchSpecRawParsed(raw)
}

// parseBatchSpecRawParsed is the raw-bytes core shared by the command entry
// points and batchAdd: the stdin/file read already happened, so callers that
// decoded the spec once (add's wrapper pre-check) never re-read the input.
func parseBatchSpecRawParsed(raw []byte) (jobbatch.Spec, int, batchSpecResumable, error) {
	// Logic-enabled strict parser: run and add both accept P1 needs/if on
	// task leaves; the served intake keeps the gated plain parser.
	spec, err := agent.ParseBatchExternalSpecJSONWithLogic(raw)
	if err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	var root struct {
		MaxAgentDepth *int  `json:"max_agent_depth"`
		Resumable     *bool `json:"resumable"`
	}
	if err := json.Unmarshal(raw, &root); err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	depth := agent.DefaultAgentDepth
	if root.MaxAgentDepth != nil {
		depth = *root.MaxAgentDepth
	}
	decl, err := batchSpecResumableFromRaw(raw)
	if err != nil {
		return jobbatch.Spec{}, 0, resumableAbsent, err
	}
	return spec, depth, decl, nil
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

// queueRunEnvelope is the subset of the child `rush run --json` envelope the
// queue runner consumes (see internal/app/app_run_result.go for the producer).
type queueRunEnvelope struct {
	SessionID  string `json:"session_id"`
	ExitReason string `json:"exit_reason"`
	// Quota diagnostics: provider-reported reset instant and a suggested
	// resume command, present when the child hit a hard provider quota.
	Error         string `json:"error"`
	QuotaResetAt  string `json:"quota_reset_at"`
	ResumeCommand string `json:"resume_command"`
	Usage         struct {
		DeltaTokens  int64   `json:"delta_tokens"`
		DeltaCostUSD float64 `json:"delta_cost_usd"`
		Session      *struct {
			TotalTokens int64   `json:"total_tokens"`
			CostUSD     float64 `json:"cost_usd"`
		} `json:"session"`
	} `json:"usage"`
	// parseErr is non-nil only when decoding failed.
	parseErr error
}

// decodeRunEnvelope decodes the child's full buffered stdout so large
// final_text fields cannot hide usage fields later in the envelope.
func decodeRunEnvelope(output []byte) (queueRunEnvelope, bool) {
	var env queueRunEnvelope
	if len(bytes.TrimSpace(output)) == 0 {
		env.parseErr = fmt.Errorf("child stdout is empty")
		return env, false
	}
	if jsonErr := json.Unmarshal(output, &env); jsonErr != nil {
		env.parseErr = jsonErr
		return env, false
	}
	return env, true
}

// appendScopeTaskArgs appends the stored write-scope flags to the spawned
// rush run argv.
func appendScopeTaskArgs(args []string, t queue.Task) []string {
	for _, p := range t.WriteScopePatterns() {
		if p != "" {
			args = append(args, "--write-scope", p)
		}
	}
	for _, p := range t.WriteDenyPatterns() {
		if p != "" {
			args = append(args, "--write-deny", p)
		}
	}
	if t.ScopeRevert {
		args = append(args, "--scope-revert")
	}
	return args
}

// applyRunFlagsToTask stores the shared run-input flags on a queue task:
// --until-review-pass, --max-attempts when the retry loop is armed, and the
// --system-prompt-include paths as a JSON array.
func applyRunFlagsToTask(t *queue.Task, f runopts.Flags) {
	t.UntilReviewPass = f.UntilReviewPass
	if f.UntilReviewPass {
		t.MaxAttempts = sql.NullInt64{Int64: int64(f.MaxAttempts), Valid: true}
	}
	t.SystemPromptIncludes = queue.EncodeSystemPromptIncludes(f.SystemPromptIncludes)
}

// appendRunOptsTaskArgs appends the stored shared run-input flags
// (--until-review-pass, --max-attempts, --system-prompt-include) to the
// spawned rush run argv, verbatim.
func appendRunOptsTaskArgs(args []string, t queue.Task) []string {
	if t.UntilReviewPass {
		args = append(args, "--until-review-pass")
		if t.MaxAttempts.Valid {
			args = append(args, "--max-attempts", strconv.FormatInt(t.MaxAttempts.Int64, 10))
		}
	}
	for _, path := range t.SystemPromptIncludePaths() {
		args = append(args, "--system-prompt-include", path)
	}
	return args
}

// batchRunLong is the help text of `batch run`.
const batchRunLong = `Run a batch spec (JSON or Ktav, from a file or standard input) in this
process. A .ktav file is parsed as Ktav; standard input is parsed as JSON
when it is a JSON document, otherwise as Ktav.

By default the batch runs standalone and unattended: the owner session has no
answering surface, so agent leaves are submitted WITHOUT a held-question
answer route. ask_question is not advertised to them and any stale or
forged ask call is rejected without a hold or a notice. For an answerable
question route, declare the batch durable or use the served intake (rush api
batch run / POST /batches) and answer with rush api batch answer.

A spec with "resumable": true, or --questions durable, makes the batch
durable. When every unfinished task waits for an answer the command prints
the questions with the answer and resume commands and exits 6; rush batch
answer stores an answer and rush batch resume continues the batch in a new
process. Only a task's own agent can ask, with a step that calls nothing
else. In a durable batch it has the ask_question tool with or without a
worker model; without one it stays read-only. A batch that cannot be saved
for a resume is refused with exit code 8 before it is created.

This command waits for the batch. There is no detached execution; --detach
is unsupported.

Every task leaf reports an output_status: available (output was read,
including a successful read of zero bytes), not_started (the leaf never
ran, e.g. a sequential stop skip), or expired (a released leaf whose
cached output is gone). --json always includes output_status; text lines
append " output_status=<value>" only for not_started and expired.

Task leaves may declare P1 logic: an author id, a nonempty needs array of
sibling ids, and an if predicate string (for example failure() or
always() && needs.guide.result == 'skipped'). A leaf with needs waits until
every named sibling is terminal and runs only when its predicate holds; an
if without a status function also requires every need to succeed, and an
unmet predicate skips the leaf. JSON "if":false is not an expression and
is rejected; use rush batch validate -f to check structure offline.

A task leaf with continue_on_error: true counts its own ordinary
failure as success for needs, sequential order and the root; the leaf
is reported completed with outcome_state failed and tolerated. Stop,
timeout and start faults are never covered.

A task leaf with timeout: "45s" (a positive Go duration string) is stopped
when one attempt runs that long and ends timed_out. Waiting for needs, for
capacity or for the first start costs nothing; after a question and a resume
the first deadline still applies. For bash and run_command it replaces their
own wall and idle limits. A timeout in the tool input beside it is refused.

A task leaf of tool "agent" with an id may declare exports_answer: true. Its
agent asks the question whose answer later steps need with answer_id set to
that id, and a sibling that needs it reads the text as answers.<id> in if,
compared with a quoted string, for example answers.review == 'yes'. The
decision is made once, after the asking step completed; without an answer the
dependant is skipped. Only a durable batch accepts the declaration.

A task leaf with an id under a parallel batch may declare matrix, up to 4
axes of up to 16 distinct strings, booleans or integers each and at most 64
combinations; it runs once per combination. matrix_bind: {limit:
matrix.<axis>} sets view's limit per combination and if may read
matrix.<axis>. needs on the id waits for every combination and reads failed,
else cancelled, else skipped, else completed.

The root may declare inputs, an object of immutable strings, booleans and
integers, which if reads as inputs.<key>. A "view" leaf with an id may declare
outputs: {kind: {source: resource_type, type: string}}; after it succeeds a
sibling that needs it reads needs.<id>.outputs.kind, "skill" or "". A producer
that did not succeed, or whose failure was tolerated, publishes nothing: the
value is null, which differs from "". if also has contains(a, b),
startsWith(a, b) and fromJSON(text).

The root, and a task leaf that has its own if, may declare env: {name:
string}, which if reads as env.<name>; a leaf's names shadow the root's. The
values are literal text: nothing is read from the environment of this
process, and nothing is passed to a tool or a child process.`
