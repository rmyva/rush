package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	appPkg "github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/app/appbatch"
	"github.com/PHPCraftdream/rush/internal/config"
	"github.com/stretchr/testify/require"
)

// gatedAfterAnswerProvider is questionProvider whose child holds its final
// reply until the gate opens, so the node keeps working after it was answered.
func gatedAfterAnswerProvider(gate <-chan struct{}) http.HandlerFunc {
	inner := questionProvider()
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), "an agent for Rush") && strings.Contains(string(body), `"role":"tool"`) {
			select {
			case <-gate:
			case <-time.After(60 * time.Second):
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		inner(w, r)
	}
}

// Once a question is answered the node must stop reporting awaiting_answer even
// though its notice stays unreacted until the node ends; otherwise a client that
// answers and waits again is told to answer the same question once more.
func TestAPIBatchQuestion_AwaitingAnswerClearsOnceAnswered(t *testing.T) {
	gate := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-gate:
		default:
			close(gate)
		}
	})
	f := newBatchFixture(t, gatedAfterAnswerProvider(gate))
	f.grantChildQuestionTools(t)
	token := f.token(t, "ask", []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, token, http.MethodPost, "/tasks", map[string]any{"prompt": "ask me something"}).accepted(t)

	_, held := f.waitAwaiting(t, token, accepted.RootID)
	answerPath := "/batches/" + accepted.RootID + "/nodes/" + held.ID + "/answer"
	require.Equal(t, http.StatusAccepted, f.do(t, token, http.MethodPost, answerPath, map[string]any{"text": "8080"}).Status)

	// The child is still working: the batch is not done, yet nothing awaits an answer.
	for range 5 {
		current := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID, nil).batch(t)
		require.False(t, current.Done, "the gated child has not finished")
		for _, node := range current.Nodes {
			require.False(t, node.AwaitingAnswer, "node %s still reports a question that was answered", node.ID)
			require.Empty(t, node.Question)
		}
		node := f.do(t, token, http.MethodGet, "/batches/"+accepted.RootID+"/nodes/"+held.ID, nil)
		require.Equal(t, http.StatusOK, node.Status, string(node.Body))
		require.NotContains(t, string(node.Body), `"awaiting_answer":true`)
		time.Sleep(50 * time.Millisecond)
	}

	close(gate)
	done := f.waitBatchDone(t, token, accepted.RootID)
	require.Equal(t, "completed", done.State)
}

// answerWaitCase is one served root with a parked child and a seeded exact
// question, plus the injectable wait seams.
type answerWaitCase struct {
	f         *batchFixture
	seams     *answerWaitSeams
	owner     string
	ownerSess string
	root      string
	node      string
	child     string
	token     int64
	path      string
	body      string
}

func newAnswerWaitCase(t *testing.T, label string) *answerWaitCase {
	t.Helper()
	release := make(chan struct{})
	f := newBatchFixtureWith(t, gatedIdleProvider(release), nil, appPkg.WithBatchExactQuestions())
	seams := controlAnswerWait(t, f.service)
	owner := f.token(t, label, []string{"read", "run"}, "ask", config.APITokenBinding{})
	accepted := f.do(t, owner, http.MethodPost, "/tasks", map[string]any{"prompt": "gate"}).accepted(t)
	ownerSess := serviceSessionID(token2ID(t, f, owner))
	leaf := f.seedExactQuestionRouted(t, ownerSess, accepted.RootID, "session", ownerSess, true)
	w := &answerWaitCase{
		f: f, seams: seams, owner: owner, ownerSess: ownerSess, root: accepted.RootID,
		node: leaf.NodeID, child: leaf.ChildSessionID.String, token: leaf.Token,
		path: "/batches/" + accepted.RootID + "/nodes/" + leaf.NodeID + "/answer-exact",
		body: exactAnswerBody(leaf.Token, 1, 1, "8080"),
	}
	t.Cleanup(func() {
		f.dropSeededQuestion(t, context.Background(), ownerSess, accepted.RootID)
		close(release)
	})
	return w
}

func TestAPIBatchAnswerExactWaitDelivered(t *testing.T) {
	w := newAnswerWaitCase(t, "w-deliver")
	waiting := w.f.goRaw(t.Context(), w.owner, http.MethodPost, w.path+"?wait=5", w.body)
	select {
	case <-w.seams.parked:
	case res := <-waiting:
		t.Fatalf("wait returned before parking: %+v", res)
	case <-time.After(10 * time.Second):
		t.Fatal("the wait never parked")
	}
	w.f.consumeExactAnswer(t, w.ownerSess, w.root, w.node, w.child, w.token)
	select {
	case res := <-waiting:
		require.NoError(t, res.err)
		receipt := decodeExactReceipt(t, res.resp, http.StatusOK)
		require.True(t, receipt.Accepted)
		require.True(t, receipt.Delivered, "consumed in time -> delivered")
		require.False(t, receipt.Replayed)
		require.NotEmpty(t, receipt.Ref)
		require.Greater(t, receipt.ConsumedRevision, int64(0))
	case <-time.After(10 * time.Second):
		t.Fatal("the wait did not observe consumption")
	}
}

func TestAPIBatchAnswerExactWaitCapAndClamp(t *testing.T) {
	t.Run("past the cap returns 202 with the ref", func(t *testing.T) {
		w := newAnswerWaitCase(t, "w-cap")
		waiting := w.f.goRaw(t.Context(), w.owner, http.MethodPost, w.path+"?wait=5", w.body)
		select {
		case <-w.seams.parked:
		case <-time.After(10 * time.Second):
			t.Fatal("the wait never parked")
		}
		w.seams.setNow(time.Unix(1006, 0))
		w.seams.ticks <- time.Time{}
		select {
		case res := <-waiting:
			require.NoError(t, res.err)
			receipt := decodeExactReceipt(t, res.resp, http.StatusAccepted)
			require.True(t, receipt.Accepted)
			require.False(t, receipt.Delivered)
			require.NotEmpty(t, receipt.Ref)
		case <-time.After(10 * time.Second):
			t.Fatal("the capped wait did not return")
		}
	})
	t.Run("wait=999 clamps to 30 seconds", func(t *testing.T) {
		w := newAnswerWaitCase(t, "w-clamp")
		w.seams.setNow(time.Unix(2000, 0))
		waiting := w.f.goRaw(t.Context(), w.owner, http.MethodPost, w.path+"?wait=999", w.body)
		select {
		case <-w.seams.parked:
		case <-time.After(10 * time.Second):
			t.Fatal("the wait never parked")
		}
		w.seams.setNow(time.Unix(2030, 0))
		w.seams.ticks <- time.Time{}
		select {
		case res := <-waiting:
			require.NoError(t, res.err)
			receipt := decodeExactReceipt(t, res.resp, http.StatusAccepted)
			require.False(t, receipt.Delivered)
			require.NotEmpty(t, receipt.Ref)
			select {
			case <-w.seams.parked:
				t.Fatal("the wait ran past the clamped 30-second cap")
			default:
			}
		case <-w.seams.parked:
			t.Fatal("a 999-second wait was not clamped to 30 seconds")
		case <-time.After(10 * time.Second):
			t.Fatal("the clamped wait did not return")
		}
	})
}

func TestAPIBatchAnswerExactWaitInvalidAndZero(t *testing.T) {
	w := newAnswerWaitCase(t, "w-invalid")
	for _, query := range []string{"wait=-1", "wait=abc", "wait=1.5", "wait=", "wait=1&wait=2"} {
		resp := w.f.do(t, w.owner, http.MethodPost, w.path+"?"+query, w.body)
		require.Equal(t, http.StatusBadRequest, resp.Status, query)
	}
	questions, _, err := w.f.app.BatchOwnerQuestions(t.Context(), w.ownerSess, w.root)
	require.NoError(t, err)
	require.Len(t, questions, 1)
	require.Equal(t, "waiting_for_answer", questions[0].Phase, "an invalid wait never accepts the answer")

	first := decodeExactReceipt(t, w.f.do(t, w.owner, http.MethodPost, w.path, w.body), http.StatusAccepted)
	require.NotEmpty(t, first.Ref)
	zero := w.f.goRaw(t.Context(), w.owner, http.MethodPost, w.path+"?wait=0", w.body)
	var zeroResp rawResponse
	select {
	case <-w.seams.parked:
		t.Fatal("wait=0 entered the wait")
	case zeroResp = <-zero:
	case <-time.After(10 * time.Second):
		t.Fatal("wait=0 did not return immediately")
	}
	require.NoError(t, zeroResp.err)
	plain := w.f.do(t, w.owner, http.MethodPost, w.path, w.body)
	require.Equal(t, http.StatusOK, plain.Status, string(plain.Body))
	require.Equal(t, string(plain.Body), string(zeroResp.resp.Body), "wait=0 is byte-identical to no wait")
	require.Equal(t, http.StatusOK, zeroResp.resp.Status)
	golden := fmt.Sprintf("{\"accepted\":true,\"delivered\":false,\"replayed\":true,\"accepted_at\":%d,\"accepted_revision\":%d,\"ref\":\"%s\"}\n",
		first.AcceptedAt, first.AcceptedRevision, first.Ref)
	require.Equal(t, golden, string(zeroResp.resp.Body))
	select {
	case <-w.seams.parked:
		t.Fatal("wait=0 entered the wait")
	default:
	}
}

func TestAPIBatchAnswerExactWaitDisconnectKeepsAnswerAccepted(t *testing.T) {
	w := newAnswerWaitCase(t, "w-cancel")
	ctx, cancel := context.WithCancel(t.Context())
	waiting := w.f.goRaw(ctx, w.owner, http.MethodPost, w.path+"?wait=5", w.body)
	select {
	case <-w.seams.parked:
	case <-time.After(10 * time.Second):
		t.Fatal("the wait never parked")
	}
	cancel()
	select {
	case res := <-waiting:
		require.Error(t, res.err, "a cancelled client request must fail")
	case <-time.After(10 * time.Second):
		t.Fatal("the cancelled wait did not return")
	}
	var acceptedRevision int64
	require.NoError(t, w.f.app.DB().QueryRowContext(t.Context(),
		`SELECT accepted_revision FROM batch_answers WHERE root_id = ? AND node_id = ?`, w.root, w.node).Scan(&acceptedRevision))
	ref := appbatch.BatchOwnerAnswerRef(w.root, w.node, w.token, 1, acceptedRevision)
	statusResp := w.f.do(t, w.owner, http.MethodGet, w.path+"/"+ref, nil)
	require.Equal(t, http.StatusOK, statusResp.Status, string(statusResp.Body))
	var status struct {
		State     string `json:"state"`
		Delivered bool   `json:"delivered"`
	}
	require.NoError(t, json.Unmarshal(statusResp.Body, &status))
	require.Equal(t, "accepted", status.State)
	require.False(t, status.Delivered)
}
