package bground

import (
	"context"
	"errors"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchflow"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchlife"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/batch/batchmeta"
	"github.com/PHPCraftdream/rush/internal/agent/tools"
	"github.com/PHPCraftdream/rush/internal/session"
)

// This file is the moved await_tasks worker/top-level glue from
// internal/agent/coordinator_await_tasks.go, relocated here from batchflow
// (the only permitted receiving child for this lane). It drives the await
// capacity (batchAwaitWorkerCap) and the child-owned ports
// (BatchAwaitParams) in runtime/batch/batchflow; every coordinator
// dependency arrives here as an explicit port, so the package holds no
// coordinator state.

// BatchAwaitNotifyModes maps each captured root to its notify mode
// ("all" default when the row's notify is unset/empty). Moved verbatim
// from internal/agent (was unexported batchAwaitNotifyModes); the root
// keeps a same-name delegate so package-agent white-box tests still
// guard it.
func BatchAwaitNotifyModes(levels session.BatchCapturedLevels) map[session.BatchLiveRef]string {
	modes := make(map[session.BatchLiveRef]string, len(levels.Roots))
	for _, root := range levels.Roots {
		mode := root.Node.Notify.String
		if !root.Node.Notify.Valid || mode == "" {
			mode = batchflow.BatchNotifyAll
		}
		modes[root.Ref] = mode
	}
	return modes
}

func awaitIdleSeconds(nodeID string, startedAt time.Time) (int64, bool) {
	progress, ok := batchmeta.JobProgressFor(nodeID)
	if !ok {
		return 0, false // unobserved: NEVER fall back to age
	}
	ref := progress.Started
	if ref.IsZero() {
		ref = startedAt
	}
	if !progress.LastOutput.IsZero() {
		ref = progress.LastOutput
	}
	if ref.IsZero() {
		return 0, false
	}
	seconds := int64(time.Since(ref).Seconds())
	if seconds < 0 {
		seconds = 0
	}
	return seconds, true
}

func awaitIdleField(nodeID string, startedAt time.Time) *int64 {
	s, ok := awaitIdleSeconds(nodeID, startedAt)
	if !ok {
		return nil
	}
	return &s
}

// BatchAwaitWaitingRefs reads the top-level AwaitTasks waiting set: every
// nonterminal "task" node under the session's captured roots. An
// incomplete capture or level read is an error, never a partial answer.
// Moved from coordinator AwaitTasks; the live reader arrives as a port.
func BatchAwaitWaitingRefs(ctx context.Context, live *session.BatchLiveReader, sessionID string) ([]tools.AwaitTaskRef, error) {
	waiting := make([]tools.AwaitTaskRef, 0)
	captured := live.BatchCaptured(ctx, []string{sessionID})
	if !captured.Complete() {
		return nil, errors.New("batch live-work capture incomplete")
	}
	for _, ref := range captured.Refs() {
		level := live.BatchLevel(ctx, ref, ref.RootID)
		if !level.Complete || level.Disappeared {
			return nil, errors.New("batch level read incomplete")
		}
		for _, node := range level.Subtree {
			if node.Kind != "task" || batchflow.BatchAwaitTerminalState(node.State) {
				continue
			}
			waiting = append(waiting, tools.AwaitTaskRef{ToolName: node.TaskKind, ToolCallID: level.Node.ToolCallID, AgeSeconds: int64(time.Since(node.StartedAt).Seconds()), IdleSeconds: awaitIdleField(node.NodeID, node.StartedAt), BatchRootID: ref.RootID, BatchNodeID: node.NodeID})
		}
	}
	return waiting, nil
}

// BatchWorkerAwaitDeps are the worker-path ports. Zero PollInterval/
// WaitCap fall back to the lower batchAwaitPollInterval/batchAwaitWorkerCap
// defaults; zero MinWaitSeconds/MaxWaitBounds keeps the lower 60..21600
// validation defaults. CaptureHook is the coordinator's
// test-only synchronization seam (production passes nil); it runs after
// the first complete snapshot read. The held-question read-hook is NOT a
// child port: the original root body fired awaitTasksWorkerQuestionReadHook
// only when the BatchHeldQuestionSource capability existed and
// ActionableHeldQuestions was actually called, so the root's HeldQuestions
// port owns that hook invocation itself (once per call, after it returns,
// even on error).
type BatchWorkerAwaitDeps struct {
	Live                 *session.BatchLiveReader
	Hints                func() (<-chan struct{}, func())
	HeldQuestions        func(context.Context) ([]batchlife.BatchHeldQuestionRoute, error)
	DurableQuestionCheck func(context.Context) error
	CaptureHook          func(sessionID, mode string)
	PollInterval         time.Duration
	WaitCap              time.Duration
	MinWaitSeconds       int
	MaxWaitBounds        int
}

// BatchWorkerAwait is the moved coordinator awaitTasksForBatchWorker: the
// delegated child's BLOCKING in-tool wait. It drives BatchAwaitWorker with
// the coordinator-owned capture/notify/question ports and maps the result
// back to tools.AwaitTasksResult with Blocked set (workers block inside the
// tool call; the arbiter is not involved).
func BatchWorkerAwait(ctx context.Context, sessionID, mode string, maxWaitSeconds int, d BatchWorkerAwaitDeps) (tools.AwaitTasksResult, error) {
	if d.Live == nil {
		return tools.AwaitTasksResult{}, errors.New("batch live reader unavailable")
	}
	var captured session.BatchCapturedRoots
	capturedHook := false
	notifyByRef := make(map[session.BatchLiveRef]string)
	result, err := batchflow.BatchAwaitWorker(ctx, batchflow.BatchAwaitParams{
		Mode: mode, MaxWaitSeconds: maxWaitSeconds,
		Capture: func(ctx context.Context) session.BatchCapturedRoots {
			captured = captured.Extend(d.Live.BatchCaptured(ctx, []string{sessionID}))
			levels := d.Live.BatchCapturedLevel(ctx, captured)
			if !capturedHook {
				capturedHook = true
				if d.CaptureHook != nil {
					d.CaptureHook(sessionID, mode)
				}
			}
			notifyByRef = BatchAwaitNotifyModes(levels)
			return captured
		},
		Levels: func(ctx context.Context) session.BatchCapturedLevels {
			return d.Live.BatchCapturedLevel(ctx, captured)
		},
		NotifyModeOf: func(ref session.BatchLiveRef) string { return notifyByRef[ref] },
		Hints:        d.Hints,
		// Zero overrides fall back to the lower defaults; see
		// BatchWorkerAwaitDeps.
		PollInterval:   d.PollInterval,
		WaitCap:        d.WaitCap,
		MinWaitSeconds: d.MinWaitSeconds,
		MaxWaitBounds:  d.MaxWaitBounds,
		// Reaction-independent held-question gate: an unanswered child
		// question (even one marked reacted by the owner's reaction flow)
		// breaks the wait instead of blocking in-tool for up to the 40m cap.
		// unknown facts (capability absent) never gate: nil, nil. The hook
		// timing is the port's own contract (see BatchWorkerAwaitDeps).
		HeldQuestions:        d.HeldQuestions,
		DurableQuestionCheck: d.DurableQuestionCheck,
	})
	if err != nil {
		return tools.AwaitTasksResult{}, err
	}
	refs := make([]tools.AwaitTaskRef, 0, len(result.Remaining))
	for _, unit := range result.Remaining {
		levels := d.Live.BatchCapturedLevel(ctx, captured)
		for _, root := range levels.Roots {
			if root.Ref == unit.Ref {
				for _, node := range root.Children {
					if node.Kind == "task" && !batchflow.BatchAwaitTerminalState(node.State) {
						refs = append(refs, tools.AwaitTaskRef{ToolName: node.TaskKind, ToolCallID: unit.ToolCallID, AgeSeconds: int64(time.Since(node.StartedAt).Seconds()), IdleSeconds: awaitIdleField(node.NodeID, node.StartedAt), BatchRootID: unit.Ref.RootID, BatchNodeID: node.NodeID})
					}
				}
			}
		}
	}
	return tools.AwaitTasksResult{Mode: mode, Blocked: true, TimedOut: result.TimedOut, FinishedCount: result.FinishedCount, WaitingFor: refs}, nil
}
