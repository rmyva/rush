package titlegen

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/stretchr/testify/require"
)

type panicModel struct {
	errModel
	ctx context.Context
}

func (m *panicModel) Stream(ctx context.Context, _ fantasy.Call) (fantasy.StreamResponse, error) {
	m.ctx = ctx
	panic("title stream boom")
}

// toolCallModel answers its first call with a tool call, later ones with an
// error so that a missing step limit fails instead of looping.
type toolCallModel struct {
	errModel
	calls atomic.Int32
}

func (m *toolCallModel) Stream(context.Context, fantasy.Call) (fantasy.StreamResponse, error) {
	if m.calls.Add(1) > 1 {
		return nil, errors.New("second step (fake)")
	}
	return func(yield func(fantasy.StreamPart) bool) {
		if !yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeToolCall, ID: "t1", ToolCallName: "ghost", ToolCallInput: "{}"}) {
			return
		}
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonToolCalls})
	}, nil
}

func startAndJoin(t *testing.T, h *fakeHost, cfg Config) {
	t.Helper()
	done := NewGen(h).Start(t.Context(), true, "sess-1", "please title me", cfg)
	require.NotNil(t, done)
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		h.reg.CancelAll()
		<-done
		t.Fatal("title goroutine did not exit")
	}
	h.wg.Wait()
}

// Without the recover in Start the panic kills the whole test process.
func TestStartContainsPanic(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	m := &panicModel{}
	model := agentcall.Model{Model: m}
	sess := &fakeSessions{}
	h := &fakeHost{sess: sess, reg: NewRegistry(), maxDu: time.Hour}
	startAndJoin(t, h, Config{FastModel: model, SmartModel: model})

	h.reg.mu.Lock()
	defer h.reg.mu.Unlock()
	require.Empty(t, h.reg.cancels)
	require.ErrorIs(t, m.ctx.Err(), context.Canceled)
	require.Equal(t, []string{agentcall.DefaultSessionName}, sess.renameTitles())
	require.Contains(t, logs.String(), "level=ERROR")
	require.Contains(t, logs.String(), "title stream boom")
	require.Contains(t, logs.String(), "(*panicModel).Stream")
}

func TestStartToolCallAnswerTakesOneStep(t *testing.T) {
	fast, smart := &toolCallModel{}, &toolCallModel{}
	h := &fakeHost{sess: &fakeSessions{}, reg: NewRegistry(), maxDu: time.Hour}
	startAndJoin(t, h, Config{
		FastModel:  agentcall.Model{Model: fast},
		SmartModel: agentcall.Model{Model: smart},
	})

	require.Equal(t, int32(1), fast.calls.Load(), "fast model")
	require.Equal(t, int32(1), smart.calls.Load(), "smart model")
}
