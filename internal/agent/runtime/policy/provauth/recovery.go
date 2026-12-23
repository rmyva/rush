// Recovery summary capacity and cleanup policy (chunk E): the COMMIT-phase
// cleanup helper, the conservative prepared-input capacity check used by
// automatic context recovery, and the recovery summary message assembly.
package provauth

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"

	"charm.land/fantasy"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/store/message"
)

// CleanupUncommittedSummary deletes a summary message whose COMMIT phase
// failed, joining the cause into the returned error. It runs on the same
// detached, bounded context as the COMMIT phase itself so cancellation
// cannot strand an uncommitted summary.
func CleanupUncommittedSummary(messages message.Service, ctx context.Context, sessionID, id string, cause error) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), SummaryCommitMaxDuration)
	defer cancel()
	return errors.Join(cause, messages.Delete(cleanupCtx, sessionID, id))
}

// RecoveryInputCapacity uses serialized UTF-8 bytes as a conservative upper
// bound, including files and every tool's advertised name/schema/description.
func RecoveryInputCapacity(model agentcall.Model, outputOverride int64, prefix string, messages []fantasy.Message, files []fantasy.FilePart, tools []fantasy.AgentTool) error {
	if model.Model == nil || int64(model.CatwalkCfg.ContextWindow) <= 0 || EffectiveMaxOutputTokens(model, outputOverride) <= 0 {
		return errors.New("automatic context recovery requires known context and output limits")
	}
	inputBudget := ModelInputBudget(model, outputOverride)
	if inputBudget <= 0 {
		return errors.New("automatic context recovery requires known context and output limits")
	}
	used, err := PreparedInputTokenCount(messages, 0, prefix)
	if err != nil {
		return errors.New("automatic context recovery cannot safely estimate prepared text input")
	}
	add := func(size int) bool {
		if size < 0 || used > math.MaxInt64-int64(size) {
			return false
		}
		used += int64(size)
		return true
	}
	for _, file := range files {
		if strings.HasPrefix(file.MediaType, "image/") || !strings.HasPrefix(file.MediaType, "text/") {
			return errors.New("automatic context recovery cannot safely estimate media input")
		}
		encoded, marshalErr := json.Marshal(file)
		if marshalErr != nil || !add(len(encoded)) {
			return errors.New("automatic context recovery cannot safely estimate attachment input")
		}
	}
	var recoveryToolBytes int64
	for _, tool := range tools {
		if tool == nil {
			return errors.New("automatic context recovery encountered an unknown tool schema")
		}
		info := tool.Info()
		if info.Name == "" {
			return errors.New("automatic context recovery encountered an unknown tool schema")
		}
		if info.Parameters == nil {
			info.Parameters = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		encoded, marshalErr := json.Marshal(info)
		if marshalErr != nil || int64(len(encoded)) > math.MaxInt64-recoveryToolBytes {
			return errors.New("automatic context recovery encountered an unknown tool schema")
		}
		recoveryToolBytes += int64(len(encoded))
	}
	if !add(int(recoveryToolBytes)) {
		return errors.New("automatic context recovery cannot safely estimate tool schemas")
	}
	if used >= inputBudget {
		return errors.New("automatic context recovery input exceeds the known safe capacity")
	}
	return nil
}

// RecoverySummarySystemMessages assembles the silent recovery summarization
// request: the embedded summary system prompt, the prepared history, then
// the built prompt as the closing user message.
func RecoverySummarySystemMessages(aiMsgs []fantasy.Message, prompt string) []fantasy.Message {
	messages := make([]fantasy.Message, 0, len(aiMsgs)+2)
	messages = append(messages, fantasy.NewSystemMessage(SummaryPromptText()))
	messages = append(messages, aiMsgs...)
	messages = append(messages, fantasy.NewUserMessage(prompt))
	return messages
}

// Codex-context-rejection detection moved from the agent root
// (lane agentretry): the marker walk, comparability probe, attachment
// cloning and history-boundary scan are pure and carry no session state.

type codexContextRejection interface {
	CodexContextRejectedBeforeOutput() bool
}

// CodexContextRejectedBeforeOutput reports whether err carries a
// CodexContextRejectedBeforeOutput marker without any NoReplay marker,
// walking (and de-duplicating) the whole wrapped-error graph.
func CodexContextRejectedBeforeOutput(err error) bool {
	if err == nil {
		return false
	}
	var markerFound, noReplay bool
	pending := []error{err}
	seen := make(map[error]struct{})
	for visited := 0; len(pending) > 0; visited++ {
		if visited >= 128 {
			return false
		}
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if current == nil {
			continue
		}
		if comparableError(current) {
			if _, ok := seen[current]; ok {
				return false
			}
			seen[current] = struct{}{}
		}
		if marker, ok := current.(codexContextRejection); ok && marker.CodexContextRejectedBeforeOutput() {
			markerFound = true
		}
		if marker, ok := current.(interface{ NoReplay() bool }); ok && marker.NoReplay() {
			noReplay = true
		}
		if _, ok := current.(interface{ NoReplay() }); ok {
			noReplay = true
		}
		if multi, ok := current.(interface{ Unwrap() []error }); ok {
			children := multi.Unwrap()
			if len(pending)+len(children) > 128-visited-1 {
				return false
			}
			pending = append(pending, children...)
		}
		if wrapped, ok := current.(interface{ Unwrap() error }); ok {
			if len(pending) >= 128-visited-1 {
				return false
			}
			pending = append(pending, wrapped.Unwrap())
		}
	}
	return markerFound && !noReplay
}

func comparableError(err error) (comparable bool) {
	defer func() {
		if recover() != nil {
			comparable = false
		}
	}()
	_ = map[error]struct{}{err: {}}
	return true
}

// CloneRecoveryAttachments deep-copies attachment content bytes.
func CloneRecoveryAttachments(attachments []message.Attachment) []message.Attachment {
	if attachments == nil {
		return nil
	}
	cloned := make([]message.Attachment, len(attachments))
	for i, attachment := range attachments {
		cloned[i] = attachment
		cloned[i].Content = append([]byte(nil), attachment.Content...)
	}
	return cloned
}

// RetainHistoryBoundary finds the original user message row that anchors a
// recovery/compaction retention window.
func RetainHistoryBoundary(msgs []message.Message, userID string) (int, bool) {
	for i := range msgs {
		if msgs[i].ID == userID {
			return i, true
		}
	}
	return 0, false
}
