package queuecmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"charm.land/catwalk/pkg/catwalk"
	"charm.land/fantasy/providers/openaicompat"
	"github.com/PHPCraftdream/rush/internal/agent"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/PHPCraftdream/rush/internal/kit/text/ktavcodec"
	"github.com/PHPCraftdream/rush/internal/session"
	"github.com/PHPCraftdream/rush/internal/session/batch/resume"
	"github.com/PHPCraftdream/rush/internal/session/jobbatch"
	"github.com/PHPCraftdream/rush/internal/store/db"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

// newSentinelGateLeaf returns the path of a release sentinel file plus a
// run_command leaf spec that stays running until the test creates that file
// (the repo's recoveryJobCommand pattern, cf.
// internal/app/async_phase4_recovery_scenarios_test.go). The batch executor
// runs run_command leaves directly, so gating needs no model provider. The
// sentinel poll makes state deterministic in both directions: running until
// released, finished within one poll iteration after release, so no orphan
// process outlives the test on Windows. The cmd loop is bounded (1..999999,
// nonzero step) so the interpreter can never wedge on a zero-step FOR, and
// checks the release sentinel every iteration. ping is the poll delay on
// Windows because the interpreter's Go coreutils middleware provides no sleep
// there; 127.0.0.1 avoids any machine-specific hostname dependency.
func newSentinelGateLeaf(t *testing.T) (release string, spec jobbatch.Spec) {
	t.Helper()
	release = filepath.ToSlash(filepath.Join(t.TempDir(), "batch-add-release"))
	var program string
	var args []string
	if runtime.GOOS == "windows" {
		// The command policy rejects a '%' payload (a cmd FOR loop) before spawn,
		// so Windows keeps the leaf live with one bounded ping (about 24 s) that
		// the release sentinel does not shorten; the cleanup waits for it.
		program = "cmd"
		args = []string{"/c", "ping -n 25 127.0.0.1 >nul"}
	} else {
		program = "sh"
		args = []string{"-c", `while [ ! -f "` + release + `" ]; do sleep 0.1; done`}
	}
	payload, err := json.Marshal(map[string]any{
		"tool":  "run_command",
		"input": map[string]any{"program": program, "args": args},
	})
	require.NoError(t, err)
	return release, jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: payload}}
}

func TestBatchAddNestedParentCommandAppendsUnderResolvedTarget(t *testing.T) {
	// Full owner App fixture: isolated config env, non-gating provider stub
	// (liveness instead comes from sentinel-gated run_command leaves) and a
	// real App with the batch runtime installed.
	owner, dataDir := newBatchCLIOwnerFixture(t)
	ctx := context.Background()
	sess, err := owner.BatchCLISession(ctx, "")
	require.NoError(t, err)
	owner.Permissions.AutoApproveSession(sess.ID)
	release, gateLeaf := newSentinelGateLeaf(t)
	// Release the sentinel even on early assertion failure so no orphan
	// process can outlive the test and hold its working directory open on
	// Windows through the TempDir cleanup (recoveryJobCommand rationale).
	t.Cleanup(func() {
		if err := os.WriteFile(release, nil, 0o644); err != nil {
			t.Logf("release sentinel write failed: %v", err)
		}
	})
	leaf := jobbatch.Spec{Task: &jobbatch.TaskSpec{Payload: []byte(`{"tool":"view","input":{"path":"x"}}`)}}
	root, err := owner.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeSequential, Items: []jobbatch.Spec{gateLeaf}}}, gateLeaf}}})
	require.NoError(t, err)
	fac, err := owner.BatchCLIStore()
	require.NoError(t, err)
	// Stored-tree reads only: Store.Read snapshots the persisted nodes without
	// reading any output, unlike BatchResult, whose per-task CLIOutput loop can
	// block until a gated leaf completes.
	snapshotNodes := func(t *testing.T, rootID string) []db.BatchNode {
		t.Helper()
		snap, err := fac.Store.Read(ctx, sess.ID, rootID)
		require.NoError(t, err)
		return snap.Nodes
	}
	nodeState := func(t *testing.T, rootID, nodeID string) db.BatchNode {
		t.Helper()
		for _, node := range snapshotNodes(t, rootID) {
			if node.NodeID == nodeID {
				return node
			}
		}
		t.Fatalf("node %s not found in stored tree", nodeID)
		return db.BatchNode{}
	}
	awaitState := func(t *testing.T, rootID, nodeID, want string) db.BatchNode {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			node := nodeState(t, rootID, nodeID)
			if node.State == want {
				return node
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s never reached %s (state %s)", nodeID, want, node.State)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	runAdd := func(t *testing.T, target string) error {
		t.Helper()
		cmd := NewBatchCmd()
		cmd.SetArgs([]string{"add", target, "--spec", "-"})
		cmd.SetIn(strings.NewReader(`{"items":[{"tool":"view","input":{"path":"added"}}]}`))
		cmd.SetContext(context.WithValue(ctx, batchCLIAppContextKey{}, owner))
		return cmd.Execute()
	}
	// Live-leaf gate: hold root+".1.1" (nested) and root+".2" (direct) in
	// running on their sentinel-waiting run_command leaves so both parents
	// stay live before any Add is attempted.
	awaitState(t, root, root+".1.1", string(jobbatch.StateRunning))
	awaitState(t, root, root+".2", string(jobbatch.StateRunning))
	targets := []struct {
		name, id, parentID, childID string
		childOrdinal                int64
	}{
		{"nested parent", root + ".1", root + ".1", root + ".1.2", 2},
		{"root", root, root, root + ".3", 3},
	}
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			before := snapshotNodes(t, root)
			require.NoError(t, runAdd(t, target.id))
			deadline := time.Now().Add(30 * time.Second)
			var added db.BatchNode
			for {
				nodes := snapshotNodes(t, root)
				if len(nodes) == len(before)+1 {
					for _, node := range nodes {
						if node.NodeID == target.childID {
							added = node
						}
					}
					if added.NodeID != "" {
						break
					}
				}
				if time.Now().After(deadline) {
					t.Fatalf("add under %s never materialized exactly one node %s", target.id, target.childID)
				}
				time.Sleep(20 * time.Millisecond)
			}
			// Inspect the persisted child: exact parent, kind, ordinal, and +1 node.
			require.True(t, added.ParentID.Valid)
			require.Equal(t, target.parentID, added.ParentID.String)
			require.Equal(t, "task", added.Kind)
			require.Equal(t, target.childOrdinal, added.Ordinal,
				"appended child %s must take the next ordinal under %s", target.childID, target.parentID)
			parent := nodeState(t, root, target.parentID)
			require.Contains(t, []string{string(jobbatch.StateRunning), string(jobbatch.StateStarting)}, parent.State,
				"parent %s must remain live", target.parentID)
			ids := map[string]bool{}
			for _, node := range before {
				ids[node.NodeID] = true
			}
			for _, id := range []string{root, root + ".1", root + ".1.1", root + ".2"} {
				require.Contains(t, ids, id, "preexisting nodes must be untouched")
			}
		})
	}
	// All gated refusals run while the gate still holds the tree still.
	afterBoth := snapshotNodes(t, root)
	// Leaf target: resolves but is refused as an append point; snapshot
	// immediately before and after via stored Store.Read (no output reads):
	// the node count and the child ID set must be byte-identical.
	beforeLeaf := snapshotNodes(t, root)
	leafErr := runAdd(t, root+".1.1")
	require.Error(t, leafErr)
	require.ErrorIs(t, leafErr, jobbatch.ErrUnsupported)
	require.NotErrorIs(t, leafErr, sql.ErrNoRows)
	afterLeaf := snapshotNodes(t, root)
	require.Len(t, afterLeaf, len(beforeLeaf), "refused leaf add must not change the node count")
	beforeLeafIDs := map[string]bool{}
	for _, node := range beforeLeaf {
		beforeLeafIDs[node.NodeID] = true
	}
	for _, node := range afterLeaf {
		require.Contains(t, beforeLeafIDs, node.NodeID, "refused leaf add must not introduce child IDs")
	}
	// Unknown target: typed lookup failure.
	require.ErrorIs(t, runAdd(t, "missing-batch-node"), sql.ErrNoRows)
	// Another process (no owner in context): point the command's --data-dir at
	// the fixture's owner data directory (ensureRootFlagStandIns, as the other
	// queuecmd tests do) so the identity lookup succeeds and the exact
	// owner-process-only refusal is asserted instead of a lookup error.
	cmd := NewBatchCmd()
	// The flag is read by the add subcommand: set it there (a local flag of the
	// parent is not inherited by a child).
	addCmd, _, findErr := cmd.Find([]string{"add"})
	require.NoError(t, findErr)
	ensureRootFlagStandIns(addCmd, dataDir)
	cmd.SetArgs([]string{"add", root, "--spec", "-"})
	cmd.SetIn(strings.NewReader(`{"items":[{"tool":"view","input":{"path":"added"}}]}`))
	cmd.SetContext(ctx)
	require.EqualError(t, cmd.Execute(), "batch add is owner-process-only; use 'rush batch stop' for cross-process control")
	require.Len(t, snapshotNodes(t, root), len(afterBoth), "failed adds must not change the tree")
	// A foreign-owner refusal through Cobra needs a second App runtime over the
	// same data directory; the process-wide MCP application owner is exclusive,
	// so a second App cannot be created in this process ("application owner is
	// already active"). That case stays covered only by the owner-process guards
	// of appbatch.BatchAdd (host and CLI-owner checks) and is an OPEN gap.
	// Release the gate and await settlement (idempotent; cleanup re-runs it
	// on failure paths before the settled-root case needs a free executor).
	var settleOnce sync.Once
	settle := func() {
		settleOnce.Do(func() {
			if err := os.WriteFile(release, nil, 0o644); err != nil {
				t.Logf("release sentinel write failed: %v", err)
			}
			waitCtx, waitCancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer waitCancel()
			if _, err := owner.BatchWait(waitCtx, sess.ID, root); err != nil {
				t.Logf("gated root %s did not settle after gate release: %v", root, err)
			}
		})
	}
	t.Cleanup(settle)
	settle()
	require.NoError(t, owner.BatchRelease(ctx, sess.ID, root))
	// Settled root: a separate root in the same app is submitted, awaited to a
	// terminal state, then targeted by add; the refusal is ErrTerminal and the
	// persisted tree is unchanged.
	settledRoot, err := owner.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{leaf}}})
	require.NoError(t, err)
	waitCtx, waitCancel := context.WithTimeout(ctx, 30*time.Second)
	_, waitErr := owner.BatchWait(waitCtx, sess.ID, settledRoot)
	waitCancel()
	require.NoError(t, waitErr)
	beforeSettled := snapshotNodes(t, settledRoot)
	cmd = NewBatchCmd()
	cmd.SetArgs([]string{"add", settledRoot, "--spec", "-"})
	cmd.SetIn(strings.NewReader(`{"items":[{"tool":"view","input":{"path":"added"}}]}`))
	cmd.SetContext(context.WithValue(ctx, batchCLIAppContextKey{}, owner))
	settledErr := cmd.Execute()
	require.ErrorIs(t, settledErr, jobbatch.ErrTerminal)
	require.Len(t, snapshotNodes(t, settledRoot), len(beforeSettled), "terminal add must not mutate the tree")
	_ = owner.BatchRelease(ctx, sess.ID, settledRoot)
}

// TestBatchCLIShowQuestionsSectionTextAndJSON pins the show questions
// section: a root with NO persisted questions keeps today's exact bytes (no
// "questions" JSON key, no text section), and a question the scope may read
// adds the section to both shapes with the exact actionable/read_only split.
// Revert-check: dropping the omitempty on batchShowTree.Questions, the
// empty-inbox early return in batchShowQuestionLines, or the status split
// fails the respective assertion.
func TestBatchCLIShowQuestionsSectionTextAndJSON(t *testing.T) {
	identity := session.BatchCLIIdentity{Owner: "owner", Host: "host", Root: "root", Runner: "runner"}
	node := session.BatchLiveNode{NodeID: "root.1", ParentID: "root", Kind: "task", State: "pending"}
	level := session.BatchLevelResult{Node: node, Subtree: []session.BatchLiveNode{node}, Complete: true}
	tree, err := renderBatchShow(identity, level)
	require.NoError(t, err)

	// Dormant: no questions this root's routes reached. The local operator
	// principal ALWAYS builds a scope (a deterministic hash never fails), so
	// suppression comes from ROUTE MATCHING (ReadLocalRootQuestions returns
	// nothing for a principal the question never reached), never from a
	// zero-scope shortcut.
	require.False(t, batchCLIQuestionScope().IsZero(), "LocalOperatorPrincipal is deterministic and never yields a zero scope")
	emptyJSON, err := json.Marshal(tree)
	require.NoError(t, err)
	require.NotContains(t, string(emptyJSON), "questions", "a root without persisted questions must keep today's bytes")
	require.Nil(t, batchShowQuestionLines(tree.Questions))

	// One actionable and one read-only question the scope may read.
	tree.Questions = []appbatch.LocalQuestion{
		{RootID: "root", NodeID: "root.1", Token: "7", Sequence: "1", Kind: "question", QuestionText: "Proceed with deploy?", Actionable: true},
		{RootID: "root", NodeID: "root.1", Token: "8", Sequence: "1", Kind: "question", QuestionText: "Rotate keys?", ReadOnly: true},
	}
	fullJSON, err := json.Marshal(tree)
	require.NoError(t, err)
	require.Contains(t, string(fullJSON), `"questions":[`)
	require.Contains(t, string(fullJSON), `"actionable":true`)
	require.Contains(t, string(fullJSON), `"read_only":true`)
	lines := batchShowQuestionLines(tree.Questions)
	require.Len(t, lines, 5)
	require.Equal(t, "questions:", lines[0])
	require.Contains(t, lines[1], "node=root.1 seq=1 token=7 status=actionable deadline=0")
	require.Contains(t, lines[2], "Proceed with deploy?")
	require.Contains(t, lines[3], "status=read_only")
	require.Contains(t, lines[4], "Rotate keys?")
}

func TestBatchCLIShowIncompleteTreeRefusesTerminalShape(t *testing.T) {
	identity := session.BatchCLIIdentity{Owner: "owner", Host: "host", Root: "root", Runner: "runner"}
	terminal := session.BatchLiveNode{NodeID: "root", Kind: "batch", State: "completed"}
	cases := []struct {
		name  string
		level session.BatchLevelResult
	}{
		{name: "incomplete terminal-looking tree", level: session.BatchLevelResult{Node: terminal, Subtree: []session.BatchLiveNode{terminal}, Complete: false}},
		{name: "failed fetch", level: session.BatchLevelResult{Err: errors.New("source unavailable"), Node: terminal, Subtree: []session.BatchLiveNode{terminal}}},
		{name: "completed state without complete snapshot", level: session.BatchLevelResult{Node: terminal, Subtree: []session.BatchLiveNode{terminal}, Complete: false}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := renderBatchShow(identity, tc.level)
			require.EqualError(t, err, "batch tree is incomplete or host status unknown")
			require.Equal(t, batchShowTree{}, got)
		})
	}
}

func TestBatchSpecParsesJSONAndKtavFilesAndStdin(t *testing.T) {
	ktav := "mode: parallel\nitems: [\n    {\n        tool: view\n        input: {\n            path: x\n        }\n    }\n]\n"
	jsonInput := `{"mode":"parallel","items":[{"tool":"view","input":{"path":"x"}}]}`
	jsonTree, err := ktavcodec.ParseJSONLossless([]byte(jsonInput))
	require.NoError(t, err)
	ktavTree, err := ktavcodec.DecodeKtav([]byte(ktav))
	require.NoError(t, err)
	require.NoError(t, ktavcodec.Equivalent(jsonTree, ktavTree))
	write := func(dir, name, body string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
		return path
	}
	dir := t.TempDir()
	for _, tc := range []struct {
		name, filename, body string
		stdin                bool
	}{
		{"json file", "spec.json", jsonInput, false},
		{"ktav file", "spec.ktav", ktav, false},
		{"json stdin", "-", jsonInput, true},
		{"ktav stdin", "-", ktav, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := tc.filename
			if !tc.stdin {
				name = write(dir, tc.filename, tc.body)
			}
			cmd := &cobra.Command{}
			cmd.Flags().String("spec", name, "")
			if tc.stdin {
				cmd.SetIn(strings.NewReader(tc.body))
			}
			spec, err := parseBatchSpec(cmd)
			require.NoError(t, err)
			require.NotNil(t, spec.Batch)
			require.Len(t, spec.Batch.Items, 1)
			require.NotNil(t, spec.Batch.Items[0].Task)
			require.JSONEq(t, `{"tool":"view","input":{"path":"x"}}`, string(spec.Batch.Items[0].Task.Payload))
		})
	}

	// CLI-LOGIC: the same run-intake parser (real file/stdin JSON and
	// Ktav) accepts P1 id/needs/if task leaves; the leaf spec keeps the
	// declared author id, needs and predicate source.
	logicJSON := `{"mode":"parallel","items":[` +
		`{"id":"guide","tool":"view","input":{"path":"a"}},` +
		`{"id":"readme","tool":"view","input":{"path":"b"}},` +
		`{"id":"join","needs":["guide","readme"],"if":"failure()","tool":"view","input":{"path":"c"}}` +
		`]}`
	logicKtav := "mode: parallel\nitems: [\n" +
		"    { id: guide, tool: view, input: { path: a } }\n" +
		"    { id: readme, tool: view, input: { path: b } }\n" +
		"    { id: join, needs: [guide, readme], if:: failure(), tool: view, input: { path: c } }\n" +
		"]\n"
	// Add fragment: the same parser applies to the owner-process add
	// intake, which appends P1 members referencing existing siblings.
	addFragment := `{"items":[{"id":"follow_up","needs":["guide"],"if":"always()","tool":"view","input":{"path":"d"}}]}`
	for _, tc := range []struct {
		name, filename, body string
		stdin                bool
		isAdd                bool
		wantItems            int
	}{
		{"logic json file", "logic.json", logicJSON, false, false, 3},
		{"logic ktav file", "logic.ktav", logicKtav, false, false, 3},
		{"logic json stdin", "-", logicJSON, true, false, 3},
		{"logic ktav stdin", "-", logicKtav, true, false, 3},
		{"add fragment json stdin", "-", addFragment, true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := tc.filename
			if !tc.stdin {
				name = write(dir, tc.filename, tc.body)
			}
			cmd := &cobra.Command{}
			cmd.Flags().String("spec", name, "")
			if tc.stdin {
				cmd.SetIn(strings.NewReader(tc.body))
			}
			spec, err := parseBatchSpec(cmd)
			require.NoError(t, err)
			require.NotNil(t, spec.Batch)
			require.Len(t, spec.Batch.Items, tc.wantItems)
			leafIndex := 2
			if tc.isAdd {
				leafIndex = 0
			}
			leaf := spec.Batch.Items[leafIndex].Task
			require.NotNil(t, leaf)
			wantPayload := `{"tool":"view","input":{"path":"c"}}`
			if tc.isAdd {
				wantPayload = `{"tool":"view","input":{"path":"d"}}`
			}
			require.JSONEq(t, wantPayload, string(leaf.Payload))
			// The parsed logic is observed through the engine's pure in-memory
			// admission API (no executor, no store): the full spec Submits with
			// its three logic leaves bound; the Add fragment is admitted under
			// an already-submitted root whose existing "guide" sibling the
			// fragment's needs reference.
			// stampTestLeafKinds fills the executor-facing Kind the App
			// pipeline stamps at translate time; the engine only needs a
			// nonempty kind.
			eng, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 4, MaxDepth: 8, MaxNodes: 16})
			require.NoError(t, err)
			if tc.isAdd {
				base := mustParseLogicSpec(t, logicJSON)
				stampTestLeafKinds(base)
				_, err = eng.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "R", Spec: base})
				require.NoError(t, err)
				stampTestLeafKinds(spec)
				_, err = eng.Apply(jobbatch.Event{Type: jobbatch.EventAdd, Parent: "R", Items: spec.Batch.Items})
			} else {
				stampTestLeafKinds(spec)
				_, err = eng.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "R", Spec: spec})
			}
			require.NoError(t, err, "parsed P1 logic must be admitted by the engine binder")
		})
	}
}

// mustParseLogicSpec parses a known-good logic spec for fixtures.
func mustParseLogicSpec(t *testing.T, raw string) jobbatch.Spec {
	t.Helper()
	spec, err := parseBatchSpec(func() *cobra.Command {
		cmd := &cobra.Command{}
		cmd.Flags().String("spec", "-", "")
		cmd.SetIn(strings.NewReader(raw))
		return cmd
	}())
	require.NoError(t, err)
	return spec
}

// stampTestLeafKinds fills the executor-facing Kind the App pipeline stamps
// at translate time (the parser leaves it empty); the engine only requires
// a nonempty kind in tests.
func stampTestLeafKinds(s jobbatch.Spec) {
	if s.Task != nil {
		if s.Task.Kind == "" {
			s.Task.Kind = "test"
		}
		return
	}
	if s.Batch == nil {
		return
	}
	for i := range s.Batch.Items {
		stampTestLeafKinds(s.Batch.Items[i])
	}
}

// TestBatchLogicJSONAndKtavEncodeTheSameDefinition proves the JSON and Ktav
// encodings of one logic-bearing batch definition are equivalent trees (not
// merely each parsed in isolation): the raw lossless trees are Equivalent
// and both intakes admit identically through the engine.
func TestBatchLogicJSONAndKtavEncodeTheSameDefinition(t *testing.T) {
	jsonInput := `{"mode":"parallel","items":[` +
		`{"id":"guide","tool":"view","input":{"path":"a"}},` +
		`{"id":"join","needs":["guide"],"if":"failure()","tool":"view","input":{"path":"c"}}` +
		`]}`
	ktavInput := "mode: parallel\nitems: [\n" +
		"    { id: guide, tool: view, input: { path: a } }\n" +
		"    { id: join, needs: [guide], if:: failure(), tool: view, input: { path: c } }\n" +
		"]\n"
	jsonTree, err := ktavcodec.ParseJSONLossless([]byte(jsonInput))
	require.NoError(t, err)
	ktavTree, err := ktavcodec.DecodeKtav([]byte(ktavInput))
	require.NoError(t, err)
	require.NoError(t, ktavcodec.Equivalent(jsonTree, ktavTree))
	// Definitions the engine would store per encoding (a dropped predicate would differ).
	var got [][]jobbatch.LogicDefinitionRecord
	for _, raw := range []string{jsonInput, ktavInput} {
		cmd := &cobra.Command{}
		cmd.Flags().String("spec", "-", "")
		cmd.SetIn(strings.NewReader(raw))
		spec, err := parseBatchSpec(cmd)
		require.NoError(t, err)
		require.Len(t, spec.Batch.Items, 2)
		var stamp func(jobbatch.Spec)
		stamp = func(s jobbatch.Spec) {
			if s.Task != nil {
				if s.Task.Kind == "" {
					s.Task.Kind = "test"
				}
				return
			}
			for i := range s.Batch.Items {
				stamp(s.Batch.Items[i])
			}
		}
		stamp(spec)
		eng, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 2, MaxDepth: 8, MaxNodes: 16})
		require.NoError(t, err)
		transition, err := eng.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "R", Spec: spec})
		require.NoError(t, err, "encoding %q", raw)
		require.Len(t, transition.Changed, 3, "encoding %q", raw)
		got = append(got, transition.Logic.Definitions)
	}
	require.Len(t, got, 2)
	require.Equal(t, got[0], got[1], "JSON and Ktav reach the engine as the same definitions")
	var join *jobbatch.LogicDefinitionRecord
	for i := range got[0] {
		if got[0][i].Name == "join" {
			join = &got[0][i]
		}
	}
	require.NotNil(t, join, "definitions %+v", got[0])
	require.Equal(t, []string{"guide"}, join.Needs)
	require.Equal(t, "failure()", join.If)
	require.True(t, join.HasIf)
}

// TestBatchSpecPreservesScalarLookingStringsAndExactPayloadBytes characterizes
// the legacy CLI wire format for JSON and Ktav external specs, including a
// nested batch. Expected payloads are literal wire bytes, not runtime output.
func TestBatchSpecPreservesScalarLookingStringsAndExactPayloadBytes(t *testing.T) {
	fixtures := filepath.Join("testdata", "legacy_batch")
	jsonInput, err := os.ReadFile(filepath.Join(fixtures, "external.json"))
	require.NoError(t, err)
	ktavInput, err := os.ReadFile(filepath.Join(fixtures, "external.ktav"))
	require.NoError(t, err)

	// JSON keeps the source key order; Ktav decoding sorts the input keys.
	const jsonTopPayload = `{"tool":"view","input":{"path":"x","count":"007","hex":"0x1f","flag":"true"}}`
	const jsonNestedPayload = `{"tool":"edit","input":{"path":"nested","count":"008"}}`
	const ktavTopPayload = `{"tool":"view","input":{"count":"007","flag":"true","hex":"0x1f","path":"x"}}`
	const ktavNestedPayload = `{"tool":"edit","input":{"count":"008","path":"nested"}}`

	for _, tc := range []struct {
		name, top, nested string
		body              []byte
	}{
		{"json", jsonTopPayload, jsonNestedPayload, jsonInput},
		{"ktav", ktavTopPayload, ktavNestedPayload, ktavInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, input := range []struct {
				name  string
				stdin bool
			}{
				{"file", false},
				{"stdin", true},
			} {
				t.Run(input.name, func(t *testing.T) {
					name := "-"
					if !input.stdin {
						name = filepath.Join(t.TempDir(), "external."+tc.name)
						require.NoError(t, os.WriteFile(name, tc.body, 0o600))
					}
					cmd := &cobra.Command{}
					cmd.Flags().String("spec", name, "")
					if input.stdin {
						cmd.SetIn(strings.NewReader(string(tc.body)))
					}
					spec, err := parseBatchSpec(cmd)
					require.NoError(t, err)
					require.NotNil(t, spec.Batch)
					require.Len(t, spec.Batch.Items, 2)
					require.NotNil(t, spec.Batch.Items[0].Task)
					require.Equal(t, tc.top, string(spec.Batch.Items[0].Task.Payload))
					nested := spec.Batch.Items[1].Batch
					require.NotNil(t, nested)
					require.Len(t, nested.Items, 1)
					require.NotNil(t, nested.Items[0].Task)
					require.Equal(t, tc.nested, string(nested.Items[0].Task.Payload))
				})
			}
		})
	}
}

func TestBatchSpecStdinDetectsKtavCommentsQuotedKeysAndRootObject(t *testing.T) {
	for _, raw := range []string{
		"## leading comment\nmode: parallel\nitems: [{tool: view, input: {path: x}}]\n",
		`"mode": parallel` + "\n" + `"items": [{"tool": view, "input": {"path": x}}]` + "\n",
		"{ mode: parallel, items: [{ tool: view, input: { path: x } }] }\n",
	} {
		cmd := &cobra.Command{}
		cmd.Flags().String("spec", "-", "")
		cmd.SetIn(strings.NewReader(raw))
		spec, err := parseBatchSpec(cmd)
		require.NoError(t, err, raw)
		require.NotNil(t, spec.Batch, raw)
		require.Len(t, spec.Batch.Items, 1, raw)
		require.NotNil(t, spec.Batch.Items[0].Task, raw)
	}
}

func TestBatchSpecRejectsMalformedKtavFileAndStdin(t *testing.T) {
	for _, tc := range []struct{ name, spec, body string }{
		{"file", "bad.ktav", "mode: [oops\n"},
		{"stdin", "-", "mode: [oops\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := tc.spec
			if name != "-" {
				name = filepath.Join(t.TempDir(), name)
				require.NoError(t, os.WriteFile(name, []byte(tc.body), 0o600))
			}
			cmd := &cobra.Command{}
			cmd.Flags().String("spec", name, "")
			if tc.spec == "-" {
				cmd.SetIn(strings.NewReader(tc.body))
			}
			_, err := parseBatchSpec(cmd)
			require.Error(t, err)
			require.Contains(t, strings.ToLower(err.Error()), "ktav decode")
		})
	}
}

func TestBatchSpecRejectsUnknownTrailingAndMixedFields(t *testing.T) {
	cases := []struct{ name, raw, contains string }{{"unknown", `{"mode":"parallel","unknown":1}`, "unknown field"}, {"trailing", `{"tool":"view","input":{}} {}`, "trailing JSON value"}, {"mixed", `{"tool":"view","mode":"parallel"}`, "task and batch fields cannot be mixed"}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			cmd.Flags().String("spec", "-", "")
			cmd.SetIn(strings.NewReader(tc.raw))
			_, err := parseBatchSpec(cmd)
			require.ErrorContains(t, err, tc.contains)
		})
	}
}

func TestBatchSpecDefaultsAndNestedValidInput(t *testing.T) {
	cmd := &cobra.Command{}
	cmd.Flags().String("spec", "-", "")
	cmd.SetIn(strings.NewReader(`{"items":[{"tool":"view","input":{"path":"x"}},{"mode":"sequential","items":[{"tool":"edit","input":{}}]}]}`))
	spec, err := parseBatchSpec(cmd)
	require.NoError(t, err)
	require.NotNil(t, spec.Batch)
	require.Equal(t, jobbatch.ModeParallel, spec.Batch.Mode)
	require.Empty(t, spec.Batch.OnFail, "parallel on_fail must stay empty; the engine owns parallel policy")
	require.Equal(t, jobbatch.NotifyAll, spec.Batch.Notify)
	require.Len(t, spec.Batch.Items, 2)
	require.NotNil(t, spec.Batch.Items[1].Batch)
	require.Equal(t, jobbatch.ModeSequential, spec.Batch.Items[1].Batch.Mode)
	require.Equal(t, jobbatch.OnFailStop, spec.Batch.Items[1].Batch.OnFail, "sequential on_fail defaults to stop")
	for i := range spec.Batch.Items {
		if spec.Batch.Items[i].Task != nil {
			spec.Batch.Items[i].Task.Kind = "test"
		}
		if spec.Batch.Items[i].Batch != nil {
			for j := range spec.Batch.Items[i].Batch.Items {
				if spec.Batch.Items[i].Batch.Items[j].Task == nil {
					t.Fatal("test fixture expected a nested leaf task")
				}
				spec.Batch.Items[i].Batch.Items[j].Task.Kind = "test"
			}
		}
	}
	engine, err := jobbatch.NewEngine(jobbatch.Limits{MaxConcurrent: 2, MaxDepth: 8, MaxNodes: 16})
	require.NoError(t, err)
	transition, err := engine.Apply(jobbatch.Event{Type: jobbatch.EventSubmit, Root: "parsed-cli-root", Spec: spec})
	require.NoError(t, err)
	require.Len(t, transition.Changed, 4)
}

func TestBatchSpecRejectsParallelOnFailIncludingNested(t *testing.T) {
	for _, raw := range []string{
		`{"mode":"parallel","on_fail":"stop","items":[{"tool":"view","input":{}}]}`,
		`{"items":[{"mode":"parallel","on_fail":"continue","items":[{"tool":"view","input":{}}]}]}`,
	} {
		cmd := &cobra.Command{}
		cmd.Flags().String("spec", "-", "")
		cmd.SetIn(strings.NewReader(raw))
		_, err := parseBatchSpec(cmd)
		require.ErrorContains(t, err, "on_fail is only valid for sequential batches")
	}
}

func TestBatchSpecSequentialExplicitOnFailValues(t *testing.T) {
	for _, onFail := range []string{"stop", "continue"} {
		cmd := &cobra.Command{}
		cmd.Flags().String("spec", "-", "")
		cmd.SetIn(strings.NewReader(fmt.Sprintf(`{"mode":"sequential","on_fail":%q,"items":[{"tool":"view","input":{}}]}`, onFail)))
		spec, err := parseBatchSpec(cmd)
		require.NoError(t, err)
		require.Equal(t, jobbatch.OnFail(onFail), spec.Batch.OnFail)
	}
}

// newBatchCLIOwnerFixture builds the shared owner-process harness: an
// isolated config env, a non-gating provider stub (its existence satisfies
// config validation, cf. newFullNewAppAt in internal/app; liveness in the
// tests comes from sentinel-gated run_command leaves instead, the repo's
// recoveryJobCommand pattern, cf. internal/app/async_phase4_recovery_
// scenarios_test.go) and a real App with the batch runtime installed.
func newBatchCLIOwnerFixture(t *testing.T) (*app.App, string) {
	t.Helper()
	// Keep both global locations private before config.Init or App.New can consult them.
	dataDir := filepath.Join(isolateConfigEnvForTests(t), "owner-data")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	store, err := config.Init(dataDir, dataDir, false)
	require.NoError(t, err)
	store.Config().Providers.Set("openaicompat", config.ProviderConfig{ID: "openaicompat", Type: openaicompat.Name, BaseURL: srv.URL, APIKey: "probe", Models: []catwalk.Model{{ID: "probe", Name: "probe", ContextWindow: 200000, DefaultMaxTokens: 1000}}})
	store.SetSelectedModelRuntime(config.SelectedModelTypeSmart, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	store.SetSelectedModelRuntime(config.SelectedModelTypeFast, config.SelectedModel{Provider: "openaicompat", Model: "probe"})
	store.SetupAgents()
	conn, err := db.Connect(context.Background(), dataDir)
	require.NoError(t, err)
	owner, err := app.New(context.Background(), conn, store)
	if err != nil {
		_ = db.ReleaseConn(conn)
	}
	require.NoError(t, err)
	t.Cleanup(owner.Shutdown)
	return owner, dataDir
}

// TestBatchAddCommandAdmitsLogicFragmentThroughCobra drives the real
// `rush batch add` command inside the owner process (owner App in the
// command context): JSON stdin and Ktav file fragments declare P1 logic —
// one referencing an existing sibling, one referencing the previously
// appended sibling — and both are admitted and observable in the stored
// tree; a name reuse is refused with duplicate_name.
func TestBatchAddCommandAdmitsLogicFragmentThroughCobra(t *testing.T) {
	owner, _ := newBatchCLIOwnerFixture(t)
	ctx := context.Background()
	sess, err := owner.BatchCLISession(ctx, "")
	require.NoError(t, err)
	owner.Permissions.AutoApproveSession(sess.ID)
	release, gateLeaf := newSentinelGateLeaf(t)
	t.Cleanup(func() {
		if err := os.WriteFile(release, nil, 0o644); err != nil {
			t.Logf("release sentinel write failed: %v", err)
		}
	})
	okInput := batchRunOKLeafInput()
	payload, err := json.Marshal(map[string]any{"tool": "run_command", "input": okInput})
	require.NoError(t, err)
	guideSpec, err := agent.ParseBatchExternalSpecJSONWithLogic([]byte(`{"id":"guide","tool":"run_command","input":{"program":"git","args":["status"]}}`))
	require.NoError(t, err)
	guideSpec.Task.Payload = payload
	root, err := owner.BatchSubmit(ctx, sess.ID, jobbatch.Spec{Batch: &jobbatch.BatchSpec{Mode: jobbatch.ModeParallel, Items: []jobbatch.Spec{guideSpec, gateLeaf}}})
	require.NoError(t, err)
	fac, err := owner.BatchCLIStore()
	require.NoError(t, err)
	awaitNode := func(t *testing.T, nodeID string) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			snap, err := fac.Store.Read(ctx, sess.ID, root)
			require.NoError(t, err)
			for _, node := range snap.Nodes {
				if node.NodeID == nodeID {
					return
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %s never appeared", nodeID)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	awaitNode(t, root+".2") // the gated leaf exists; the root stays live
	runAdd := func(t *testing.T, specPath, stdin string) error {
		t.Helper()
		cmd := NewBatchCmd()
		args := []string{"add", root}
		if specPath != "" {
			args = append(args, "--spec", specPath)
		} else {
			args = append(args, "--spec", "-")
		}
		cmd.SetArgs(args)
		if stdin != "" {
			cmd.SetIn(strings.NewReader(stdin))
		}
		cmd.SetContext(context.WithValue(ctx, batchCLIAppContextKey{}, owner))
		return cmd.Execute()
	}
	// JSON stdin fragment: references the existing sibling "guide".
	jsonFragment := `{"items":[{"id":"follow_up","needs":["guide"],"if":"always()","tool":"view","input":{"path":"d"}}]}`
	require.NoError(t, runAdd(t, "", jsonFragment))
	awaitNode(t, root+".3")
	// Ktav file fragment: raw-string `if::`, references the appended
	// sibling "follow_up" from the previous fragment.
	ktavPath := filepath.Join(t.TempDir(), "fragment.ktav")
	ktavFragment := "items: [\n    { id: follow_up2, needs: [follow_up], if:: failure(), tool: view, input: { path: e } }\n]\n"
	require.NoError(t, os.WriteFile(ktavPath, []byte(ktavFragment), 0o600))
	require.NoError(t, runAdd(t, ktavPath, ""))
	awaitNode(t, root+".4")
	// The complementary input forms: a JSON file and Ktav on stdin.
	jsonPath := filepath.Join(t.TempDir(), "fragment.json")
	jsonFileFragment := `{"items":[{"id":"follow_up3","needs":["follow_up2"],"if":"always()","tool":"view","input":{"path":"g"}}]}`
	require.NoError(t, os.WriteFile(jsonPath, []byte(jsonFileFragment), 0o600))
	require.NoError(t, runAdd(t, jsonPath, ""))
	awaitNode(t, root+".5")
	ktavStdin := "items: [\n    { id: follow_up4, needs: [follow_up3], if:: failure(), tool: view, input: { path: h } }\n]\n"
	require.NoError(t, runAdd(t, "", ktavStdin))
	awaitNode(t, root+".6")
	// Name reuse (a sibling that already exists) is refused by the binder.
	require.ErrorContains(t, runAdd(t, "", `{"items":[{"id":"guide","tool":"view","input":{"path":"f"}}]}`), "duplicate_name")
	// Release the gate so no orphan process outlives the test.
	require.NoError(t, os.WriteFile(release, nil, 0o644))
	waitCtx, waitCancel := context.WithTimeout(ctx, 60*time.Second)
	defer waitCancel()
	_, err = owner.BatchWait(waitCtx, sess.ID, root)
	require.NoError(t, err)
	require.NoError(t, owner.BatchRelease(ctx, sess.ID, root))
}

// forceQueuecmdPrincipalChecked swaps a queuecmd identity-lookup seam for the
// duration of the test and restores it via t.Cleanup. The swap mutates
// package state, so tests using it must NOT be parallel.
func forceQueuecmdPrincipalChecked(t *testing.T, seam *func() (resume.RoutePrincipal, error), fn func() (resume.RoutePrincipal, error)) {
	t.Helper()
	prev := *seam
	*seam = fn
	t.Cleanup(func() { *seam = prev })
}

// TestBatchCLIQuestionScopeRefusesFailedIdentityLookup: a failed OS user
// lookup must yield the ZERO scope (show then renders nothing) instead of a
// credential hashed from the empty string.
func TestBatchCLIQuestionScopeRefusesFailedIdentityLookup(t *testing.T) {
	forceQueuecmdPrincipalChecked(t, &batchShowPrincipalChecked, func() (resume.RoutePrincipal, error) {
		return resume.RoutePrincipal{}, errors.New("forced identity lookup failure")
	})
	require.True(t, batchCLIQuestionScope().IsZero(), "without an authenticated identity the scope is zero: show keeps today's bytes")
}

// TestBatchAnswerRefusesWithoutIdentityBeforeDBConnect: with the identity
// lookup forced to fail, batch answer refuses with exit code 8 / reason
// "unavailable" BEFORE opening the database — no database file is created
// in a fresh data directory.
func TestBatchAnswerRefusesWithoutIdentityBeforeDBConnect(t *testing.T) {
	forceQueuecmdPrincipalChecked(t, &batchLocalPrincipalChecked, func() (resume.RoutePrincipal, error) {
		return resume.RoutePrincipal{}, errors.New("forced identity lookup failure")
	})
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	cmd := NewBatchAnswerCmd()
	ensureRootFlagStandIns(cmd, dataDir)
	cmd.SetArgs([]string{"root1", "root1", "--stdin"})
	err := cmd.Execute()
	require.Error(t, err)
	var typed *batchAnswerError
	require.ErrorAs(t, err, &typed)
	require.Equal(t, 8, typed.ExitCode(), "identity failure is an unavailable refusal")
	require.Equal(t, "unavailable", typed.reason)
	entries, readErr := os.ReadDir(root)
	require.NoError(t, readErr)
	require.Empty(t, entries, "the refusal must happen BEFORE the database is created: nothing on disk")
}
