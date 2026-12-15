package responsesws

// OpenCode gateways reject every tool result on their chat-completions API
// with a narrow HTTP 400 (`validation_error`, `input/N/output`) while the
// Responses API accepts the same exchange. A model that reaches that error is
// retried ONCE on Responses; only a successful retry is learned into the
// stage-A apimode store, so the next build routes straight to Responses. A
// failed retry returns the original error and learns nothing.

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"log/slog"
	"net/http"
	"regexp"
	"sync"

	"charm.land/fantasy"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit/apimode"
)

var openCodeToolResultOutputPattern = regexp.MustCompile(`input/\d+/output`)

// openCodeRetry is what one wrapped model needs: the learned-record identity,
// the stage-A store and the builder of the Responses provider.
type openCodeRetry struct {
	providerID, baseURL, modelID string
	store                        *apimode.Store
	alternate                    func() (fantasy.Provider, error)
}

// openCodeResponsesRetry returns the wrapper for a chat-completions OpenCode
// provider. The Responses provider is built lazily, from the same resolved
// base URL, key, headers and client as the existing Responses branch.
func (b *ProviderBuildComponent) openCodeResponsesRetry(providerID, baseURL, modelID, apiKey string, headers map[string]string, httpClient *http.Client) func(fantasy.Provider) fantasy.Provider {
	retry := &openCodeRetry{
		providerID: providerID, baseURL: baseURL, modelID: modelID, store: b.deps.APIStore(),
		alternate: func() (fantasy.Provider, error) {
			return modelkit.BuildOpenCodeResponsesProvider(baseURL, apiKey, headers, httpClient)
		},
	}
	return func(p fantasy.Provider) fantasy.Provider { return &openCodeRetryProvider{inner: p, retry: retry} }
}

type openCodeRetryProvider struct {
	inner fantasy.Provider
	retry *openCodeRetry
}

func (p *openCodeRetryProvider) Name() string { return p.inner.Name() }

func (p *openCodeRetryProvider) LanguageModel(ctx context.Context, modelID string) (fantasy.LanguageModel, error) {
	lm, err := p.inner.LanguageModel(ctx, modelID)
	if err != nil || modelID != p.retry.modelID {
		return lm, err
	}
	return &openCodeRetryModel{inner: lm, retry: p.retry}, nil
}

// openCodeRetryModel retries Generate and Stream once. After a successful
// retry the Responses model is kept and every later call goes straight to it.
type openCodeRetryModel struct {
	inner fantasy.LanguageModel
	retry *openCodeRetry

	mu      sync.Mutex
	learned fantasy.LanguageModel
}

func (m *openCodeRetryModel) learnedModel() fantasy.LanguageModel {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.learned
}

// pick is the model object calls use: the learned one once a retry succeeded.
func (m *openCodeRetryModel) pick() fantasy.LanguageModel {
	if lm := m.learnedModel(); lm != nil {
		return lm
	}
	return m.inner
}

func (m *openCodeRetryModel) Provider() string { return m.inner.Provider() }
func (m *openCodeRetryModel) Model() string    { return m.inner.Model() }

func (m *openCodeRetryModel) GenerateObject(ctx context.Context, call fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	return m.pick().GenerateObject(ctx, call)
}

func (m *openCodeRetryModel) StreamObject(ctx context.Context, call fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	return m.pick().StreamObject(ctx, call)
}

func (m *openCodeRetryModel) Generate(ctx context.Context, call fantasy.Call) (*fantasy.Response, error) {
	if lm := m.learnedModel(); lm != nil {
		return lm.Generate(ctx, call)
	}
	resp, err := m.inner.Generate(ctx, call)
	if err != nil && shouldRetryOpenCode(err, call.Prompt) {
		if alt, aerr := m.alternateModel(ctx); aerr == nil {
			if retried, rerr := alt.Generate(ctx, call); rerr == nil {
				m.learn(alt)
				return retried, nil
			} else {
				slog.Debug("OpenCode Responses retry failed; returning the original error", "provider", m.retry.providerID, "model", m.retry.modelID, "error", rerr)
			}
		}
	}
	return resp, err
}

func (m *openCodeRetryModel) Stream(ctx context.Context, call fantasy.Call) (fantasy.StreamResponse, error) {
	if lm := m.learnedModel(); lm != nil {
		return lm.Stream(ctx, call)
	}
	sr, err := m.inner.Stream(ctx, call)
	if err != nil {
		// Nothing was returned, so nothing was delivered: still retryable.
		if sr == nil && shouldRetryOpenCode(err, call.Prompt) {
			if alt, ok := m.tryAlternate(ctx, call); ok {
				return alt, nil
			}
		}
		return sr, err
	}
	return m.peek(ctx, call, sr), nil
}

// peek inspects ONLY the first upstream part. The SDK reports a request
// failure as a first error part, before anything reaches the caller; every
// other first part is yielded at once and the rest of the same stream is
// relayed one part at a time (iter.Pull runs the upstream only when asked:
// nothing is read ahead or buffered).
func (m *openCodeRetryModel) peek(ctx context.Context, call fantasy.Call, sr fantasy.StreamResponse) fantasy.StreamResponse {
	return func(yield func(fantasy.StreamPart) bool) {
		next, stop := iter.Pull(iter.Seq[fantasy.StreamPart](sr))
		defer stop()
		first, ok := next()
		if !ok {
			return
		}
		if first.Type == fantasy.StreamPartTypeError && shouldRetryOpenCode(first.Error, call.Prompt) {
			if alt, ok := m.tryAlternate(ctx, call); ok {
				alt(yield)
				return
			}
		}
		relay(first, next, yield)
	}
}

// tryAlternate starts the Responses stream and keeps it only when its FIRST
// part is not an error; only then is the Responses model learned.
func (m *openCodeRetryModel) tryAlternate(ctx context.Context, call fantasy.Call) (fantasy.StreamResponse, bool) {
	alt, err := m.alternateModel(ctx)
	if err != nil {
		slog.Debug("OpenCode Responses retry failed", "provider", m.retry.providerID, "model", m.retry.modelID, "error", err)
		return nil, false
	}
	asr, err := alt.Stream(ctx, call)
	if err != nil || asr == nil {
		slog.Debug("OpenCode Responses retry failed", "provider", m.retry.providerID, "model", m.retry.modelID, "error", err)
		return nil, false
	}
	next, stop := iter.Pull(iter.Seq[fantasy.StreamPart](asr))
	first, ok := next()
	if !ok || first.Type == fantasy.StreamPartTypeError {
		stop()
		slog.Debug("OpenCode Responses retry failed", "provider", m.retry.providerID, "model", m.retry.modelID)
		return nil, false
	}
	m.learn(alt)
	return func(yield func(fantasy.StreamPart) bool) {
		defer stop()
		relay(first, next, yield)
	}, true
}

func relay(first fantasy.StreamPart, next func() (fantasy.StreamPart, bool), yield func(fantasy.StreamPart) bool) {
	for part, ok := first, true; ok; part, ok = next() {
		if !yield(part) {
			return
		}
	}
}

func (m *openCodeRetryModel) alternateModel(ctx context.Context) (fantasy.LanguageModel, error) {
	provider, err := m.retry.alternate()
	if err != nil {
		return nil, err
	}
	return provider.LanguageModel(ctx, m.retry.modelID)
}

// learn keeps the Responses model and records the switch for later builds.
func (m *openCodeRetryModel) learn(alt fantasy.LanguageModel) {
	m.mu.Lock()
	first := m.learned == nil
	if first {
		m.learned = alt
	}
	m.mu.Unlock()
	if !first {
		return
	}
	slog.Info("OpenCode request retried on the Responses API after a tool-result validation error",
		"provider", m.retry.providerID, "model", m.retry.modelID, "api", string(apimode.Responses))
	if m.retry.store == nil {
		return
	}
	if err := m.retry.store.Put(m.retry.providerID, m.retry.baseURL, m.retry.modelID, apimode.Responses); err != nil {
		slog.Warn("Failed to learn OpenCode API mode", "provider", m.retry.providerID, "model", m.retry.modelID, "error", err)
	}
}

// shouldRetryOpenCode is the trigger: HTTP 400, the signature in the response
// BODY (never in headers), and a prompt that really carries a tool result.
func shouldRetryOpenCode(err error, prompt fantasy.Prompt) bool {
	var providerErr *fantasy.ProviderError
	if !errors.As(err, &providerErr) || providerErr.StatusCode != http.StatusBadRequest {
		return false
	}
	body := providerErr.ResponseBody
	if i := bytes.Index(body, []byte("\r\n\r\n")); i >= 0 {
		body = body[i+4:] // the SDK may keep the raw dump: drop status line and headers.
	}
	if !bytes.Contains(body, []byte("validation_error")) || !openCodeToolResultOutputPattern.Match(body) {
		return false
	}
	return promptHasToolResult(prompt)
}

// promptHasToolResult: at least one tool-result part with content; an empty
// tool-role message sends nothing on the wire.
func promptHasToolResult(prompt fantasy.Prompt) bool {
	for _, msg := range prompt {
		if msg.Role != fantasy.MessageRoleTool {
			continue
		}
		for _, part := range msg.Content {
			if part == nil || part.GetType() != fantasy.ContentTypeToolResult {
				continue
			}
			if result, ok := fantasy.AsContentType[fantasy.ToolResultPart](part); ok && result.Output != nil {
				return true
			}
		}
	}
	return false
}
