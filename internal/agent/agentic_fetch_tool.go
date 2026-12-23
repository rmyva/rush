package agent

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/prompt"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchexec/childagent"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchinst/installwire"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/bground"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/exec/turnstep"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/toolwrap"
	"github.com/PHPCraftdream/rush/internal/agent/safety/permission"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	sessionwake "github.com/PHPCraftdream/rush/internal/session/state/sessionwake"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/google/uuid"
)

type privateFetchIngressKey struct{}

type privateFetchCoordinatorKey struct{}

// privateFetchIngressTool is the root compatibility alias over the moved
// private fetch ingress shell
// (internal/agent/runtime/policy/toolwrap/ingress.go); the ingress
// assertions keep compiling until their files move.
type privateFetchIngressTool = toolwrap.PrivateFetchIngressTool

// newPrivateFetchIngressShell arms one private tool through the moved
// shell: the root-owned pinned registry and the pre-built childagent.PinnedInvoke
// pass through the shell's Registry/Invoke fields — no package-agent
// identifiers cross into toolwrap.
func newPrivateFetchIngressShell(tool fantasy.AgentTool, leaves *toolwrap.PolicyLeafRegistry, invoke childagent.PinnedInvoke) *toolwrap.PrivateFetchIngressTool {
	return &toolwrap.PrivateFetchIngressTool{
		AgentTool: tool,
		Registry:  leaves,
		Invoke: func(ctx context.Context, leaf fantasy.AgentTool, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			return invoke(ctx, leaf, call)
		},
	}
}

func withPrivateFetchIngress(ctx context.Context, invoke childagent.PinnedInvoke) context.Context {
	return context.WithValue(ctx, privateFetchIngressKey{}, invoke)
}

// buildPrivateFetchTools builds the delegated sub-agent's private toolset.
// R12-H2a round 2: the CALLER owns the build-resource scope and passes it
// explicitly — this function reads nothing from ctx for scoping and has NO
// fallback. A nil scope with an armed ingress fails closed through
// armPrivateFetchIngress.
func buildPrivateFetchTools(ctx context.Context, list []fantasy.AgentTool, authorizer permission.RestrictedRunAuthorizer, scope *buildResourceScope) toolwrap.PolicyToolBuild {
	built := toolwrap.NewPolicyToolBuildForContext(ctx, toolwrap.DecoratePolicyTools(list, authorizer, nil, true))
	// R11F (M3) flag-on: resolve the ONE authority (explicit ctx binding
	// only — the process-global fallback is eliminated, R12-H2 §1.3), pin
	// this build's leaves under a fresh identity and re-arm every private
	// tool through the R7d childagent.PinnedInvoke. No binding leaves the legacy
	// in-process tools.
	ingress := privateFetchIngressFor(ctx)
	if ingress != nil {
		return armPrivateFetchIngress(ctx, built, ingress, scope)
	}
	invoke, _ := ctx.Value(privateFetchIngressKey{}).(childagent.PinnedInvoke)
	if invoke == nil {
		return built
	}
	ingressList := make([]fantasy.AgentTool, len(built.Tools))
	for i, tool := range built.Tools {
		ingressList[i] = newPrivateFetchIngressShell(tool, built.Leaves, invoke)
	}
	built.Tools = ingressList
	return built
}

// privateFetchIngressFor resolves the batch ingress for the private fetch
// build: ONLY an explicitly bound value. R12-H2 §1.3: the provider-bound
// process-global fallback is eliminated — delegation/private-fetch
// resolution never touches processCoordinatorBatchBinding.
func privateFetchIngressFor(ctx context.Context) BatchWorkIngress {
	ingress, _ := ctx.Value(privateFetchIngressKey{}).(BatchWorkIngress)
	return ingress
}

// armPrivateFetchIngress pins the build's leaf registry and wraps every
// private tool so its Run enters the ONE authority. A pin failure fails
// closed: the tools refuse rather than fall back to the old path.
// R11F round-2 (P1-5c): the invocation Policy template carries the pinned
// RegistryID/RestrictedToolset identity; see batchArmingPolicyNote (batch_
// install_policy.go) for the documented contract on FolderScope/RunAllowlist/
// CustomDisk at this arming point.
// R12-H2 §1.2: the pin takes a Construction owner released in the call's
// build-resource scope; a missing manager or scope fails closed.
func armPrivateFetchIngress(ctx context.Context, built toolwrap.PolicyToolBuild, ingress BatchWorkIngress, scope *buildResourceScope) toolwrap.PolicyToolBuild {
	registryID, err := ingress.PinLeafRegistry(built.Leaves)
	if err == nil {
		// Record the pinned identity on the build so owners of the build can
		// observe the CONSTRUCTION they pin (the capability manager deletes
		// the identity index entry when its last owner goes).
		built.RegistryID = registryID
		var caps *diskCapabilityManager
		if bw, ok := ingress.(*batchWorkIngress); ok {
			caps = bw.caps
		}
		switch {
		case caps == nil:
			err = ErrDiskProviderUnavailable
		case scope == nil:
			err = errors.New("agentic fetch: no build-resource scope in the trusted call state")
		default:
			constructionKey := diskOwnerKey{kind: diskOwnerConstruction, instance: uuid.NewString(), registryID: registryID}
			if err = caps.acquireConstruction("", registryID, constructionKey.instance); err == nil {
				scope.Register(func() { caps.release(constructionKey) })
			}
		}
	}
	if err != nil {
		for i, tool := range built.Tools {
			built.Tools[i] = errBatchIngressTool{AgentTool: tool, err: err}
		}
		return built
	}
	coord, _ := ctx.Value(privateFetchCoordinatorKey{}).(*coordinator)
	wall, idle := coord.resolveBackgroundJobTimeouts(ctx)
	tpl := BatchInvocation{
		RegistryID:                      registryID,
		Origin:                          "agentic_fetch",
		BackgroundJobDefaultTimeout:     wall,
		BackgroundJobDefaultIdleTimeout: idle,
		BackgroundJobDefaultsSet:        true,
		// R12-H2a (P1-3): the restricted toolset is the REAL toolset
		// fingerprint of the pinned build (the executor's hasToolset checks
		// the comma-joined leaf names), not the registry ID — a
		// provider-backed private payload must pass hasToolset at the
		// executor without bypassing it.
		Policy: batchLeafPolicyContext{RegistryID: registryID, RestrictedToolset: installwire.ToolsetFingerprint(built.Tools), RoleContract: agentcall.CloneRoleContractForCall(toolwrap.RoleContractForToolBuild(ctx, built.Tools))},
	}
	invoke := batchPinnedInvoke(ingress, tpl)
	ingressList := make([]fantasy.AgentTool, len(built.Tools))
	for i, tool := range built.Tools {
		ingressList[i] = newPrivateFetchIngressShell(tool, built.Leaves, invoke)
	}
	built.Tools = ingressList
	return built
}

func (c *coordinator) agenticFetchTool(_ context.Context, client *http.Client) (fantasy.AgentTool, error) {
	if client == nil {
		// SSRF-guarded by default: agentic_fetch takes a model-controlled
		// URL (and hands it, plus this same client, to the web_fetch/
		// web_search/sourcegraph tools of the spawned sub-agent), so it
		// carries the same loopback/private/metadata exfiltration risk
		// download/fetch were guarded against — see
		// internal/agent/tools/ssrf_guard.go.
		client = tools.NewSSRFGuardedClient(30*time.Second, false)
	}

	return fantasy.NewParallelAgentTool(
		tools.AgenticFetchToolName,
		toolwrap.AgenticFetchToolDescription(),
		func(ctx context.Context, params tools.AgenticFetchParams, call fantasy.ToolCall) (fantasy.ToolResponse, error) {
			remaining, depthErr := MaxAgentDepthFrom(ctx)
			if depthErr != nil {
				return fantasy.ToolResponse{}, depthErr
			}
			if remaining == 0 {
				return fantasy.NewTextErrorResponse(ErrAgentDepthExceeded.Error()), nil
			}
			childCtx, depthErr := WithAgentDepth(ctx, remaining)
			if depthErr != nil {
				return fantasy.ToolResponse{}, depthErr
			}
			// R12-H2a (P1-3): stamp the coordinator's OWN batch binding's
			// ingress into the sub-agent context so the delegated child run
			// (and the leaf invocation context it derives) resolves private
			// fetch dispatch through the ONE per-App authority instead of the
			// eliminated process-global fallback. No binding, no stamp — the
			// private tools keep their legacy in-process behavior.
			if ingress := coordinatorPrivateFetchIngress(c); ingress != nil {
				childCtx = context.WithValue(childCtx, privateFetchIngressKey{}, ingress)
			}
			validationResult, err := toolwrap.ValidateAgenticFetchParams(childCtx, params)
			if err != nil {
				return fantasy.NewTextErrorResponse(err.Error()), nil
			}

			remaining, depthErr = effectiveParentAgentDepth(childCtx, c.sessions, validationResult.SessionID)
			if depthErr != nil {
				return fantasy.ToolResponse{}, depthErr
			}
			if remaining == 0 {
				return fantasy.NewTextErrorResponse(ErrAgentDepthExceeded.Error()), nil
			}
			childCtx, depthErr = WithAgentDepth(childCtx, remaining)
			if depthErr != nil {
				return fantasy.ToolResponse{}, depthErr
			}

			// Determine description based on mode.
			var description string
			if params.URL != "" {
				description = fmt.Sprintf("Fetch and analyze content from URL: %s", params.URL)
			} else {
				description = "Search the web and analyze results"
			}

			p, err := c.permissions.Request(
				ctx,
				permission.CreatePermissionRequest{
					SessionID:   validationResult.SessionID,
					Path:        c.cfg.WorkingDir(),
					ToolCallID:  call.ID,
					ToolName:    tools.AgenticFetchToolName,
					Action:      "fetch",
					Description: description,
					Params:      tools.AgenticFetchPermissionsParams(params),
				},
			)
			if err != nil {
				return fantasy.ToolResponse{}, err
			}
			if !p {
				return tools.NewPermissionDeniedResponse(), nil
			}

			tmpDir, err := os.MkdirTemp(c.cfg.Config().Options.DataDirectory, "rush-fetch-*")
			if err != nil {
				return fantasy.NewTextErrorResponse(fmt.Sprintf("Failed to create temporary directory: %s", err)), nil
			}
			defer os.RemoveAll(tmpDir)

			var fullPrompt string

			if params.URL != "" {
				// URL mode: fetch the URL content first.
				content, err := tools.FetchURLAndConvert(ctx, client, params.URL)
				if err != nil {
					return fantasy.NewTextErrorResponse(fmt.Sprintf("Failed to fetch URL: %s", err)), nil
				}

				hasLargeContent := len(content) > tools.LargeContentThreshold

				if hasLargeContent {
					tempFile, err := os.CreateTemp(tmpDir, "page-*.md")
					if err != nil {
						return fantasy.NewTextErrorResponse(fmt.Sprintf("Failed to create temporary file: %s", err)), nil
					}
					tempFilePath := tempFile.Name()

					if _, err := tempFile.WriteString(content); err != nil {
						tempFile.Close()
						return fantasy.NewTextErrorResponse(fmt.Sprintf("Failed to write content to file: %s", err)), nil
					}
					tempFile.Close()

					fullPrompt = fmt.Sprintf("%s\n\nThe web page from %s has been saved to: %s\n\nUse the view and grep tools to analyze this file and extract the requested information.", params.Prompt, params.URL, tempFilePath)
				} else {
					fullPrompt = fmt.Sprintf("%s\n\nWeb page URL: %s\n\n<webpage_content>\n%s\n</webpage_content>", params.Prompt, params.URL, content)
				}
			} else {
				// Search mode: let the sub-agent search and fetch as needed.
				fullPrompt = fmt.Sprintf("%s\n\nUse the web_search tool to find relevant information. Break down the question into smaller, focused searches if needed. After searching, use web_fetch to get detailed content from the most relevant results.", params.Prompt)
			}

			// Heartbeat attribution: fetch's real call-point role is fast, its
			// model is an explicit per-call build (design pt. 1/3).
			childCtx = callbeat.WithHeartbeat(childCtx, validationResult.SessionID, heartbeat.PurposeFetch, "fast", callbeat.HbSourcePerCall)

			promptOpts := []prompt.Option{
				prompt.WithWorkingDir(tmpDir),
			}

			promptTemplate, err := prompt.NewPrompt("agentic_fetch", string(toolwrap.AgenticFetchPromptTmpl()), promptOpts...)
			if err != nil {
				return fantasy.ToolResponse{}, fmt.Errorf("error creating prompt: %s", err)
			}

			_, fast, err := c.buildAgentModels(ctx, true)
			if err != nil {
				return fantasy.ToolResponse{}, fmt.Errorf("error building models: %s", err)
			}

			// Pinned explicitly: this tool resolves its model just above, and
			// the prompt must come from the same generation.
			systemPrompt, err := promptTemplate.Build(ctx, fast.Model.Provider(), fast.Model.Model(), c.cfg, c.cfg.Config(), false)
			if err != nil {
				return fantasy.ToolResponse{}, fmt.Errorf("error building system prompt: %s", err)
			}

			fastProviderCfg, ok := c.cfg.Config().Providers.Get(fast.ModelCfg.Provider)
			if !ok {
				return fantasy.ToolResponse{}, errors.New("fast model provider not configured")
			}

			webFetchTool := tools.NewWebFetchTool(tmpDir, client)
			webSearchTool := tools.NewWebSearchTool(client)
			// Not wrapped for error logging here: NewSessionAgent wraps
			// whatever it is handed, so this slice is covered by
			// construction rather than by remembering to do it at each
			// site. See logged_tool.go.
			fetchTools := []fantasy.AgentTool{
				webFetchTool,
				webSearchTool,
				tools.NewGlobTool(tmpDir, c.permissions),
				tools.NewGrepTool(tmpDir, c.cfg.Config().Tools.Grep, c.permissions),
				tools.NewSourcegraphTool(client),
				tools.NewViewTool(c.permissions, c.filetracker, nil, tmpDir),
			}

			// R12-H2a round 2: the private build pins its construction in an
			// EXPLICIT scope — the child incarnation's own scope when this
			// runs as a batch agent leaf (the driver stamps one onto the run
			// context), otherwise a handler-local scope closed when the
			// fetch returns (the handler blocks until the delegated child
			// completes). The coordinator's shared scope is no longer a
			// fallback here.
			scope := callBuildScopeFrom(childCtx)
			if scope == nil {
				scope = newBuildResourceScope()
				defer scope.Close()
			}
			fetchBuild := buildPrivateFetchTools(context.WithValue(childCtx, privateFetchCoordinatorKey{}, c), fetchTools, toolwrap.RestrictedRunAuthorizer(c.permissions), scope)

			// Sub-agent tools run without hook interception. The top-level
			// `agentic_fetch` call itself is already wrapped from the coder's
			// side; firing hooks again for every inner tool call would run
			// the user's hooks N times per delegated turn.

			agent := NewSessionAgent(SessionAgentOptions{
				SmartModel:           fast, // Use fast model for both (fetch does not need the smart slot)
				FastModel:            fast,
				SystemPromptPrefix:   fastProviderCfg.SystemPromptPrefix,
				SystemPrompt:         systemPrompt,
				DisableAutoSummarize: c.cfg.Config().Options.DisableAutoSummarize,
				IsYolo:               c.permissions.SkipRequests(),
				// IsSubAgent: true — this agent runs via runSubAgent below,
				// so it must be classified as a sub-agent for
				// effectiveToolCleanupGrace() (see agent.go, task #205) to
				// give it NO grace on its own watchdog. Left unset (false)
				// here made this nested delegation invisible to that
				// distinction: it was treated as top-level, so it got the
				// same 90s grace as the actual parent — recreating #200's
				// symmetric-cancel-out bug specifically for the
				// agentic_fetch path. Found by @oh's review.
				IsSubAgent:     true,
				Sessions:       c.sessions,
				Messages:       c.messages,
				Config:         c.cfg,
				Tools:          fetchBuild.Tools,
				RestrictedRuns: toolwrap.RestrictedRunAuthorizer(c.permissions),
			})

			return c.runSubAgent(childCtx, subAgentParams{
				Agent:          agent,
				SessionID:      validationResult.SessionID,
				AgentMessageID: validationResult.AgentMessageID,
				ToolCallID:     call.ID,
				Prompt:         fullPrompt,
				SessionTitle:   "Fetch Analysis",
				SessionSetup: func(sessionID string) {
					c.permissions.AutoApproveSession(sessionID)
				},
			})
		},
	), nil
}

// stepCallClass and its constants alias the leaf classifier's verdict type
// (runtime/exec/turnstep) for the root guard, reaction chain and their tests.
type stepCallClass = turnstep.StepCallClass

const (
	stepCallAct     = turnstep.StepCallAct
	stepCallRead    = turnstep.StepCallRead
	stepCallReread  = turnstep.StepCallReread
	stepCallWait    = turnstep.StepCallWait
	stepCallRefused = turnstep.StepCallRefused
	stepCallNeutral = turnstep.StepCallNeutral
	stepCallNoWrite = turnstep.StepCallNoWrite
)

// readSpan is a half-open line window [start, end); end == math.MaxInt means
// "to the end of the file". Bounds come from the call's own request, so the
// tail past EOF is an acceptable over-estimate.
type readSpan struct{ start, end int }

func toLeafSpan(sp readSpan) turnstep.ReadSpan {
	return turnstep.ReadSpan{Start: sp.start, End: sp.end}
}

func fromLeafSpan(sp turnstep.ReadSpan) readSpan { return readSpan{start: sp.Start, end: sp.End} }

// readCoverage maps a cleaned file path to the line windows already read in
// this turn. A nil map means "coverage is not tracked at all", which makes
// every windowed read a fresh read.
type readCoverage map[string][]readSpan

// covered reports whether sp lies entirely inside the union of the windows
// recorded for path.
func (c readCoverage) covered(path string, sp readSpan) bool {
	if sp.end <= sp.start {
		return true // an empty window reads nothing
	}
	reach := sp.start
	for _, s := range mergeSpans(c[filepath.Clean(path)]) {
		if s.end <= reach {
			continue
		}
		if s.start > reach {
			return false // a gap opens before sp.end
		}
		reach = s.end
		if reach >= sp.end {
			return true
		}
	}
	return false
}

// add records sp for path, keeping that path's windows sorted and merged.
func (c readCoverage) add(path string, sp readSpan) {
	if c == nil || sp.end <= sp.start {
		return
	}
	key := filepath.Clean(path)
	c[key] = mergeSpans(append(c[key], sp))
}

// clear drops every recorded window (an act, a message insert or a trim all
// mean "the file may have changed").
func (c readCoverage) clear() {
	for key := range c {
		delete(c, key)
	}
}

// snapshot deep-copies the coverage for a concurrent reader (a tool wrapper).
func (c readCoverage) snapshot() readCoverage {
	out := make(readCoverage, len(c))
	for key, spans := range c {
		out[key] = append(make([]readSpan, 0, len(spans)), spans...)
	}
	return out
}

// mergeSpans sorts windows by start and merges overlapping or touching ones in
// a single pass. Files are small, so a copy plus sort beats an interval tree.
func mergeSpans(spans []readSpan) []readSpan {
	if len(spans) < 2 {
		return spans
	}
	out := append(make([]readSpan, 0, len(spans)), spans...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].start != out[j].start {
			return out[i].start < out[j].start
		}
		return out[i].end < out[j].end
	})
	merged := out[:1]
	for _, s := range out[1:] {
		last := &merged[len(merged)-1]
		if s.start <= last.end {
			if s.end > last.end {
				last.end = s.end
			}
			continue
		}
		merged = append(merged, s)
	}
	return merged
}

func isWaitOnlyCall(call fantasy.ToolCallContent) bool {
	return turnstep.IsWaitOnlyCall(call)
}

// namedSpan is one read window of one file, taken from a call's own input.
type namedSpan struct {
	path string
	span readSpan
}

// readSpans extracts the line windows a view/fs_read call asked for, one per
// item for fs_read's batch form. Any other tool, an unparsable input, or a
// fs_read item the real tool itself would reject yields no window for it --
// the guard does not punish input it cannot read. The parse itself lives in
// the leaf package (turnstep.ReadSpans).
func readSpans(call fantasy.ToolCallContent) []namedSpan {
	leaf := turnstep.ReadSpans(call)
	out := make([]namedSpan, 0, len(leaf))
	for _, named := range leaf {
		out = append(out, namedSpan{path: named.Path, span: fromLeafSpan(named.Span)})
	}
	return out
}

func asyncCapRefused(result fantasy.ToolResultContent) bool {
	return turnstep.AsyncCapRefused(result)
}

// stepClassifyCtx carries the turn-scoped state a classification may consult.
// A zero ctx (nil seen) is the #1113 configuration: reread detection is off
// and every windowed read counts as a fresh read.
type stepClassifyCtx struct {
	seen readCoverage // nil: reread detection impossible; view/fs_read classify as read
}

// seam hands the coverage and the restricted-action table to the leaf
// classifier through its use-point seams; the coverage callback runs at the
// classifier's original readSpans parse site and reads an untracked map
// (nil seen) as fresh windows.
func (cx stepClassifyCtx) seam() turnstep.StepClassifyCtx {
	return turnstep.StepClassifyCtx{
		RestrictedAction: func(toolName string) string { action, _ := toolwrap.RestrictedToolAction(toolName); return action },
		CoveredWindows: func(call fantasy.ToolCallContent) (int, bool) {
			spans := turnstep.ReadSpans(call)
			if len(spans) == 0 {
				return 0, false
			}
			for _, named := range spans {
				if cx.seen == nil || !cx.seen.covered(named.Path, fromLeafSpan(named.Span)) {
					return len(spans), false
				}
			}
			return len(spans), true
		},
	}
}

// classifyStepCall delegates the verdict to the leaf classifier
// (runtime/exec/turnstep.ClassifyStepCall) against this root ctx's seams.
func classifyStepCall(call fantasy.ToolCallContent, result fantasy.ToolResultContent, cx stepClassifyCtx) stepCallClass {
	return turnstep.ClassifyStepCall(call, result, cx.seam())
}

// Sub-agent delegation, skill discovery, and the subagentsComponent host
// port. The component bodies and their three cohesive child-owned ports
// (SubDispatchPort/SubModelPort/SubPolicyPort) live in
// internal/agent/runtime/bground (subagentrun.go, subagents.go); the
// declarations below — the root subAgentParams alias and the
// child-role-contract loader (delegation_role.go keeps the root-facing
// name), plus one coordinator adapter method — were relocated verbatim out
// of the deleted internal/agent/subagents_component.go into this existing
// file. The thin coordinator delegates and the concrete host adapter's
// exported port methods live in coordinator_tools.go. Driver-registry
// types live in subagent_drivers_component.go.

// subAgentParams aliases the moved child-owned parameter struct: field names
// and types are identical (SessionAgent/RequestedModelRole are agentcall
// aliases), so all root constructors compile unchanged.
type subAgentParams = bground.SubAgentParams

// loadChildRoleContract delegates to the moved body
// (runtime/bground.LoadChildRoleContract), supplying this package's
// ErrAgentRoleUnconfigured sentinel.
func loadChildRoleContract(ctx context.Context, sessions coresession.Service, childID string) (*coresession.RoleContract, error) {
	return bground.LoadChildRoleContract(ctx, sessions, childID, ErrAgentRoleUnconfigured)
}

func (h coordinatorSubAgentHost) knownChildSessionsHint(ctx context.Context, owner string) string {
	return bground.KnownChildSessionsHint(ctx, h.Sessions(), owner)
}

// Root-private test overrides for the values awaitTasksForBatchWorker injects
// into bground.BatchWorkerAwaitDeps (which forwards them into
// batchflow.BatchAwaitParams: poll interval, wait cap, min bound, max
// bound). Production leaves them all zero: zero PollInterval/WaitCap falls
// back to the lower batchAwaitPollInterval/batchAwaitWorkerCap defaults, and
// zero MinWaitSeconds/MaxWaitBounds keeps the lower 60..21600 validation
// defaults. Tests set them to shrink timing without exporting any test-only
// production symbol in the receiving children (bground/batchflow).

// Тестовый барьер после первого чтения held-вопросов, не до него.
var awaitTasksWorkerQuestionReadHook atomic.Pointer[func(string, string)]

// AwaitTasks implements tools.AwaitControl. Refuses with a model-safe error
// when nothing is running (open wake schedules do NOT count as work);
// otherwise reports the live rows and, for "all", arms the arbiter's
// sleepAll flag so the launch decision defers turns until the work finishes.
func (c *coordinator) AwaitTasks(ctx context.Context, sessionID, mode string, maxWaitSeconds int) (tools.AwaitTasksResult, error) {
	if bind := coordinatorBatchBindingFor(c); bind == nil || bind.live == nil {
		return tools.AwaitTasksResult{}, errors.New("batch live reader unavailable")
	}
	if maxWaitSeconds != 0 && (maxWaitSeconds < awaitTasksMinWaitSeconds || maxWaitSeconds > awaitTasksMaxWaitSeconds) {
		return tools.AwaitTasksResult{}, fmt.Errorf(
			"max_wait_seconds must be between %d and %d, or omitted",
			awaitTasksMinWaitSeconds, awaitTasksMaxWaitSeconds)
	}
	// A delegated child gets BLOCKING semantics: its turn runs synchronously
	// inside the orchestrator's agent tool call, so a StopTurn-shaped result
	// would falsely report the delegation as finished. Workers block inside
	// the tool call instead; the arbiter is not involved.
	if c.sessions != nil {
		isWorker, err := c.isDurableDelegationChild(ctx, sessionID)
		if err != nil {
			return tools.AwaitTasksResult{}, err
		}
		if isWorker {
			return c.awaitTasksForBatchWorker(ctx, sessionID, mode, maxWaitSeconds)
		}
	}
	bind := coordinatorBatchBindingFor(c)
	waiting, err := bground.BatchAwaitWaitingRefs(ctx, bind.live, sessionID)
	if err != nil {
		return tools.AwaitTasksResult{}, err
	}

	// A held child question refuses BOTH modes before any sleep/timer is
	// armed: the parent must answer (inject_agent) rather than sleep past
	// its own child. The tool layer (internal/agent/tools/await_tasks.go)
	// turns any error into NewTextErrorResponse WITHOUT the StopTurn flag,
	// so the refusal stays a model-visible turn-continuing message.
	if refusal := c.heldQuestionAwaitRefusal(ctx, sessionID); refusal != nil {
		return tools.AwaitTasksResult{}, refusal
	}

	if len(waiting) == 0 {
		return tools.AwaitTasksResult{}, errors.New("nothing is running; continue or finish")
	}
	res := tools.AwaitTasksResult{Mode: mode, WaitingFor: waiting}
	var create func() (string, error)
	if maxWaitSeconds > 0 {
		create = func() (string, error) {
			view, err := c.ScheduleWakeOnceDelay(ctx, sessionID, int64(maxWaitSeconds),
				fmt.Sprintf(sessionwake.AwaitTasksMaxWaitPrefix+" %d task(s) may still be running: %s",
					len(waiting), batchlife.AwaitTaskSummary(waiting)))
			return view.ScheduleID, err
		}
	}
	id, err := c.armAwait(ctx, sessionID, mode == "all", create)
	if err != nil {
		return tools.AwaitTasksResult{}, err
	}
	res.MaxWaitScheduleID = id
	return res, nil
}

// batchAwaitNotifyModes is a delegate: the body moved to
// bground.BatchAwaitNotifyModes (runtime/bground/await_worker.go), which
// drives batchflow's await capacity and child-owned ports. The root name
// stays so package-agent white-box tests keep guarding it.
func batchAwaitNotifyModes(levels session.BatchCapturedLevels) map[session.BatchLiveRef]string {
	return bground.BatchAwaitNotifyModes(levels)
}

func (c *coordinator) awaitTasksForBatchWorker(ctx context.Context, sessionID, mode string, maxWaitSeconds int) (tools.AwaitTasksResult, error) {
	// Delegate: the body moved to bground.BatchWorkerAwait
	// (runtime/bground/await_worker.go), which drives the await capacity
	// (batchAwaitWorkerCap) and the child-owned ports (BatchAwaitParams) in
	// runtime/batch/batchflow. The coordinator keeps
	// only its own port wiring: binding live reader, driver hints,
	// held-question source, test hooks and override vars.
	bind := coordinatorBatchBindingFor(c)
	if bind == nil || bind.live == nil {
		return tools.AwaitTasksResult{}, errors.New("batch live reader unavailable")
	}
	questionHook := false
	return bground.BatchWorkerAwait(ctx, sessionID, mode, maxWaitSeconds, bground.BatchWorkerAwaitDeps{
		Live:  bind.live,
		Hints: func() (<-chan struct{}, func()) { return c.driverHints.Subscribe(sessionID) },
		// Reaction-independent held-question gate: an unanswered child
		// question (even one marked reacted by the owner's reaction flow)
		// breaks the wait instead of blocking in-tool for up to the 40m cap.
		// unknown facts (capability absent) never gate: nil, nil — and the
		// question-read hook must NOT fire in that case, exactly like the
		// original inline body: the hook fires once, after
		// ActionableHeldQuestions actually returned (even with an error).
		DurableQuestionCheck: func(ctx context.Context) error {
			return batchlife.RefuseDurableQuestionAction(ctx, coordinatorBatchCutoverFacts(c), sessionID, batchlife.DurableQuestionScopeOwner)
		},
		HeldQuestions: func(ctx context.Context) ([]batchlife.BatchHeldQuestionRoute, error) {
			src, ok := coordinatorBatchCutoverFacts(c).(batchlife.BatchHeldQuestionSource)
			if !ok {
				return nil, nil
			}
			routes, err := src.ActionableHeldQuestions(ctx, sessionID)
			if !questionHook {
				questionHook = true
				if hook := awaitTasksWorkerQuestionReadHook.Load(); hook != nil {
					(*hook)(sessionID, mode)
				}
			}
			return routes, err
		},
		CaptureHook: func(id, m string) {
			if hook := awaitTasksWorkerSnapshotHook.Load(); hook != nil {
				(*hook)(id, m)
			}
		},
		// Zero overrides fall back to the lower defaults; see the override
		// var block above.
		PollInterval:   awaitTasksWorkerBatchPollIntervalOverride,
		WaitCap:        awaitTasksWorkerBatchWaitCapOverride,
		MinWaitSeconds: awaitTasksWorkerBatchMinWaitOverride,
		MaxWaitBounds:  awaitTasksWorkerBatchMaxWaitOverride,
	})
}

// Per-invocation call-result identity reporting for internal/app's terminal
// reconciliation (R8-3, round-8 audit): the type, methods and context
// helpers moved to runtime/bground (callresult.go, the receiving child with
// capacity); the root keeps this alias and these delegates so the external
// exported identity (agent.CallResultRecorder / NewCallResultRecorder /
// WithCallResultRecorder) and the package-agent helpers
// (callResultRecorderFrom / withoutCallResultRecorder) are preserved.

type CallResultRecorder = bground.CallResultRecorder

// NewCallResultRecorder returns a recorder that has not yet captured an ID.
func NewCallResultRecorder() *CallResultRecorder { return bground.NewCallResultRecorder() }

// WithCallResultRecorder arms rec as the call-result recorder for the
// DIRECT runInternal invocation ctx is handed to. internal/app is the only
// intended caller.
func WithCallResultRecorder(ctx context.Context, rec *CallResultRecorder) context.Context {
	return bground.WithCallResultRecorder(ctx, rec)
}

// callResultRecorderFrom returns the recorder armed on ctx, or nil when the
// caller did not arm one (every non-ExecuteRun caller: interrupt replay,
// compaction, sub-agent delegation).
func callResultRecorderFrom(ctx context.Context) *CallResultRecorder {
	return bground.RecorderFrom(ctx)
}

// withoutCallResultRecorder detaches any recorder from ctx so a nested
// runInternal reached through this turn's tools (a sub-agent's child
// session shares ctx) observes nil and cannot overwrite the top-level
// caller's own captured ID with a child session's unrelated message.
func withoutCallResultRecorder(ctx context.Context) context.Context {
	return bground.WithoutRecorder(ctx)
}

// ExternalInterruptSource is a delegate alias: the interface moved to
// runtime/bground (coordinator_ports.go); internal/app's exported identity
// agent.ExternalInterruptSource is preserved.
type ExternalInterruptSource = bground.ExternalInterruptSource

// PollExternalInterrupt is a delegate: the body moved to
// bground.PollExternalInterrupt (coordinator_ports.go) behind the
// InterruptPollPort; the coordinator keeps only port wiring.
func (c *coordinator) PollExternalInterrupt(ctx context.Context, sessionID string, beforeDelivery func() error) (string, error) {
	return bground.PollExternalInterrupt(ctx, interruptPollPort{c}, sessionID, beforeDelivery)
}

// interruptPollPort adapts the coordinator to bground.InterruptPollPort.
type interruptPollPort struct{ c *coordinator }

func (a interruptPollPort) IsExternalDriver(sessionID string) bool {
	return a.c.driverHints.IsExternalDriver(sessionID)
}

func (a interruptPollPort) IsSessionBusy(sessionID string) bool { return a.c.IsSessionBusy(sessionID) }

func (a interruptPollPort) HandleInterruptTickObserved(ctx context.Context, sessionID string, observeDelivery func(string), beforeDelivery func() error) (bool, error) {
	return a.c.handleInterruptTickObserved(ctx, sessionID, observeDelivery, beforeDelivery)
}

func (a interruptPollPort) ClearSleepAll(sessionID string) { a.c.clearSleepAll(sessionID) }

func (a interruptPollPort) BumpHint(sessionID string) { a.c.driverHints.BumpHint(sessionID) }

func (a interruptPollPort) TickTimeout() time.Duration { return interruptTickOperationTimeout }

// recreatePendingInjectRow is a delegate: the body moved to
// bground.RecreatePendingInjectRow (coordinator_ports.go).
func (c *coordinator) recreatePendingInjectRow(originalCtx context.Context, call SessionAgentCall) error {
	return bground.RecreatePendingInjectRow(originalCtx, pendingInjectPort{c}, bground.PendingInjectRetry{
		InjectID: call.InjectID, SessionID: call.SessionID, ExistingMessageID: call.ExistingMessageID,
	})
}

// restorePendingInjectRow is a delegate: the body moved to
// bground.RestorePendingInjectRow (coordinator_ports.go).
func (c *coordinator) restorePendingInjectRow(originalCtx context.Context, pi *coresession.PendingInject) error {
	return bground.RestorePendingInjectRow(originalCtx, pendingInjectPort{c}, pi)
}

// reconcileInterruptInjectEnqueue is a delegate: the body moved to
// bground.ReconcileInterruptInjectEnqueue (coordinator_ports.go).
func (c *coordinator) reconcileInterruptInjectEnqueue(originalCtx context.Context, pi coresession.PendingInject, idempotencyKey string) error {
	return bground.ReconcileInterruptInjectEnqueue(originalCtx, pendingInjectPort{c}, pi, idempotencyKey)
}

// pendingInjectPort adapts the coordinator to bground.PendingInjectPort.
type pendingInjectPort struct{ c *coordinator }

func (a pendingInjectPort) GetMessage(ctx context.Context, sessionID, id string) (message.Message, error) {
	return a.c.messages.Get(ctx, sessionID, id)
}

func (a pendingInjectPort) CreatePendingInject(ctx context.Context, inject coresession.PendingInject) error {
	return a.c.sessions.CreatePendingInject(ctx, inject)
}

func (a pendingInjectPort) ReconcileInterruptInjectEnqueue(ctx context.Context, pi coresession.PendingInject, idempotencyKey string) error {
	return a.c.sessions.ReconcileInterruptInjectEnqueue(ctx, pi, idempotencyKey)
}

// Safe default background-job wall/idle timeouts (vars so tests can shrink
// them). Wall 30m is the safety deadline for a genuinely long job (matches the
// prior --stall-timeout default and gives builds/tests room); idle 10m (no
// output AND no process-tree CPU/IO progress) catches a hung-quiet job ~3x
// sooner without idle-killing a job that prints or makes progress.
var (
	defaultBackgroundJobTimeout     = 30 * time.Minute
	defaultBackgroundJobIdleTimeout = 10 * time.Minute
)

// resolveBackgroundJobTimeouts returns the effective default wall/idle
// deadlines. Wall: CallOptions (<0 = explicit off, >0 = wall override), else
// config BackgroundJobDefaultTimeoutSeconds (<=0 = explicit off, >0 =
// seconds), else the safe default wall (30m); an explicit wall OFF disables
// BOTH limits. Idle: config BackgroundJobIdleTimeoutSeconds (nil = default
// idle 10m; <=0 = off; >0 = seconds), ELSE the safe default idle 10m; a
// positive wall override (CallOptions/config/per-call) does NOT disable the
// idle default. Explicit wall off => idle 0; nil coordinator is safe.
func (c *coordinator) resolveBackgroundJobTimeouts(ctx context.Context) (wall, idle time.Duration) {
	if opts := callOptionsFrom(ctx); opts != nil {
		if opts.BackgroundJobDefaultTimeout < 0 {
			return 0, 0
		}
		wall = opts.BackgroundJobDefaultTimeout
	}
	var wallCfg, idleCfg *int
	if c != nil && c.cfg != nil {
		if opts := c.cfg.Config().Options; opts != nil {
			wallCfg, idleCfg = opts.BackgroundJobDefaultTimeoutSeconds, opts.BackgroundJobIdleTimeoutSeconds
		}
	}
	if wall == 0 {
		if wallCfg == nil {
			wall = defaultBackgroundJobTimeout
		} else if *wallCfg > 0 {
			wall = time.Duration(*wallCfg) * time.Second
		} else {
			return 0, 0 // explicit wall off disables both limits
		}
	}
	idle = defaultBackgroundJobIdleTimeout
	if idleCfg != nil {
		idle = 0
		if *idleCfg > 0 {
			idle = time.Duration(*idleCfg) * time.Second
		}
	}
	return wall, idle
}

func (c *coordinator) resolveBackgroundJobDefaultTimeout(ctx context.Context) time.Duration {
	wall, _ := c.resolveBackgroundJobTimeouts(ctx)
	return wall
}

// jobTimeoutDefaultsForInvocation falls back to package defaults for fixtures
// that never stamped resolved timeouts.
func jobTimeoutDefaultsForInvocation(inv BatchInvocation) (wall, idle time.Duration) {
	if inv.BackgroundJobDefaultsSet {
		return inv.BackgroundJobDefaultTimeout, inv.BackgroundJobDefaultIdleTimeout
	}
	return defaultBackgroundJobTimeout, defaultBackgroundJobIdleTimeout
}
