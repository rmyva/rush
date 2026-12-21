package ping

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	journal "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/journal"
	modelatoms "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/atoms"

	"charm.land/fantasy"
	"charm.land/fantasy/providers/anthropic"
	"charm.land/fantasy/providers/azure"
	"charm.land/fantasy/providers/bedrock"
	"charm.land/fantasy/providers/google"
	"charm.land/fantasy/providers/openai"
	"charm.land/fantasy/providers/openaicompat"
	"charm.land/fantasy/providers/openrouter"
	"charm.land/fantasy/providers/vercel"
	"github.com/PHPCraftdream/rush/internal/agent/provider/cliprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/codexprovider"
	"github.com/PHPCraftdream/rush/internal/agent/provider/hyper"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/contract/agentcall"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/modelkit"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/callbeat"
	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/usage"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/config"
	modeluse "github.com/PHPCraftdream/rush/internal/serve/cmd/modelctl/models/use"
	"github.com/PHPCraftdream/rush/internal/session/heartbeat"
	openaisdk "github.com/charmbracelet/openai-go/option"
	"github.com/spf13/cobra"
)

var pingCmd = &cobra.Command{
	Use:   "ping [--role smart|fast|worker|reviewer|<custom role>] [--model <atom-or-provider/model>] [--json] [--timeout 1m] [--prompt \"<custom>\"]",
	Args:  cobra.NoArgs,
	Short: "Ping a configured model to verify connectivity and API key",
	Long: `Send a minimal request to the configured model to verify connectivity,
API key validity, and measure latency. Works with any provider: API-based
(Anthropic, OpenAI, Google, …) and CLI-based (claude, gemini, codex, qwen).

A system prompt instructs the model to reply with exactly "OK". Any other
response sets status=degraded (for CLI models, any non-empty reply counts
as ok because the local CLI injects its own system context).

Auth/quota errors set status=error with exit code 1.
Timeouts set status=timeout with exit code 2.

Text output reports the effective context window and source.

--role selects which model slot to ping: smart (the default, same as
'rush ping') | fast (same as 'rush ping-fast') | worker (the
optional cheap delegated-work slot) | reviewer (the optional strongest
slot). worker/reviewer ping as "not configured" unless already set via
"rush models use --worker/--reviewer <model>" (or the web UI /
rush.json directly). Any custom role from 'rush roles list' is accepted
by its exact name and pings the model (and effort) that role maps to.

--model pings an ad-hoc model directly instead of a persisted slot — accepts
an atom short code (glm5_turbo, oh, ox-high) or raw "provider/model[@effort]"
(zai/glm-5.3, zai/glm-5.3@max). Nothing is written to config: the model
selection lives only for this one ping. Unlike 'rush models use', the raw
provider/model form does NOT require the model id to already be listed in
the provider's known catalog — this is the way to test-probe a brand-new
model id (e.g. one just announced, not yet added as an atom) before
committing it anywhere. The provider prefix itself still has to be a
configured provider, since real credentials come from there. Mutually
exclusive with --role.`,
	Example: `
# Ping whichever smart model is currently configured
rush ping

# Ping the fast slot without switching to ping-fast
rush ping --role fast

# Ping the smart slot explicitly
rush ping --role smart

# Ping the optional worker/reviewer slots (if configured)
rush ping --role worker
rush ping --role reviewer

# Ping a custom role by its exact name (see 'rush roles list')
rush ping --role reader

# Ping the fast model slot
rush ping-fast

# First set the model, then ping (API provider)
rush models use glm5_turbo glm5_turbo && rush ping

# Set a CLI model and ping it (Claude via local CLI)
rush models use fh hh && rush ping

# Set Opus 4.8 via short code and ping
rush models use ox hl && rush ping --timeout 60s

# Ping a model directly without touching persisted config
rush ping --model glm5_turbo
rush ping --model zai/glm-5.2@max

# Probe a brand-new model id not yet in the provider's known catalog
# (and not yet an atom) — the raw form skips catalog validation entirely
rush ping --model zai/glm-5.3

# Machine-readable JSON
rush ping --json

# Custom prompt and timeout
rush ping --timeout 30s --prompt "Reply with yes or no"
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		role, _ := cmd.Flags().GetString("role")
		modelFlag, _ := cmd.Flags().GetString("model")

		if modelFlag != "" && role != "" {
			return fmt.Errorf("--model and --role are mutually exclusive — use one or the other")
		}

		a, err := cmdkit.SetupApp(cmd)
		if err != nil {
			return err
		}
		defer a.Shutdown()

		if modelFlag != "" {
			sel, rerr := resolvePingModel(a.Config(), modelFlag)
			if rerr != nil {
				return rerr
			}
			return runPing(cmd, a, "", &sel)
		}

		modelType, roleSel, rerr := resolvePingTarget(a.Config(), role)
		if rerr != nil {
			return rerr
		}
		return runPing(cmd, a, modelType, roleSel)
	},
}

var pingFastCmd = &cobra.Command{
	Use:   "ping-fast [--json] [--timeout 1m] [--prompt \"<custom>\"]",
	Args:  cobra.NoArgs,
	Short: "Ping the fast model to verify connectivity and API key",
	Long: `Same as 'rush ping' but for the configured fast model slot.
Works with any provider type — API or CLI.`,
	Example: `
# Ping the fast model
rush ping-fast

# CLI model in the fast slot
rush models use oh hl && rush ping-fast

# Machine-readable JSON
rush ping-fast --json

# With 30s timeout
rush ping-fast --timeout 30s
  `,
	RunE: func(cmd *cobra.Command, args []string) error {
		a, err := cmdkit.SetupApp(cmd)
		if err != nil {
			return err
		}
		defer a.Shutdown()
		return runPing(cmd, a, config.SelectedModelTypeFast, nil)
	},
}

type PingResult struct {
	Provider         string  `json:"provider"`
	Model            string  `json:"model"`
	Effort           string  `json:"effort,omitempty"`
	Atom             string  `json:"atom,omitempty"`
	PeakHours        *string `json:"peak_hours,omitempty"`
	Status           string  `json:"status"`
	LatencyMs        int64   `json:"latency_ms"`
	Response         string  `json:"response,omitempty"`
	PromptTokens     int64   `json:"prompt_tokens,omitempty"`
	CompletionTokens int64   `json:"completion_tokens,omitempty"`
	CostUSD          float64 `json:"cost_usd,omitempty"`
	Error            *string `json:"error"`
}

// runPing pings either a persisted model slot (modelType, when override is
// nil) or an ad-hoc model (override, built by resolvePingModel from --model
// — modelType is ignored in that case). override is never written back to
// config; it only ever lives as a local config.SelectedModel value for the
// duration of this one call.
func runPing(cmd *cobra.Command, a *app.App, modelType config.SelectedModelType, override *config.SelectedModel) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	timeout, _ := cmd.Flags().GetDuration("timeout")
	customPrompt, _ := cmd.Flags().GetString("prompt")

	if timeout <= 0 {
		timeout = time.Minute
	}

	cfg := a.Config()
	store := a.Store()

	// Get effective model — either the ad-hoc override (--model) or the
	// resolved persisted slot.
	var modelCfg config.SelectedModel
	if override != nil {
		modelCfg = *override
	} else {
		var ok bool
		modelCfg, ok = cfg.Models[modelType]
		if !ok {
			msg := fmt.Sprintf("%s model not configured", modelType)
			result := PingResult{
				Status: "error",
				Error:  &msg,
			}
			if asJSON {
				return json.NewEncoder(os.Stdout).Encode(result)
			}
			return fmt.Errorf("%s", msg)
		}
	}

	// Get provider config
	providerCfg, ok := cfg.Providers.Get(modelCfg.Provider)
	if !ok {
		msg := fmt.Sprintf("provider %q not found", modelCfg.Provider)
		result := PingResult{
			Provider: modelCfg.Provider,
			Model:    modelCfg.Model,
			Status:   "error",
			Error:    &msg,
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		return fmt.Errorf("%s", msg)
	}

	// Display-only peak-hours indicator. Computed once here (providerCfg is
	// now available) and attached to every PingResult built below. Ping is a
	// diagnostic: this never gates the real network call.
	var peakHoursLabel *string
	if s := formatProviderPeakHoursStatus(providerCfg.PeakHours, time.Now()); s != "" {
		peakHoursLabel = &s
	}

	// Prepare context with timeout
	ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
	defer cancel()

	// Attribute this ping's model calls in the heartbeat snapshot.
	ctx = heartbeat.WithContext(ctx, heartbeat.Context{
		SessionID: "ping",
		Purpose:   heartbeat.PurposePing,
		Role:      "ping",
		Source:    "per-call",
	})

	cwd, _ := cmdkit.ResolveCwd(cmd)

	// Build the provider
	provider, err := buildPingProvider(ctx, store, providerCfg, &modelCfg, cwd)
	if err != nil {
		msg := err.Error()
		result := PingResult{
			Provider: modelCfg.Provider,
			Model:    modelCfg.Model,
			Status:   "error",
			Error:    &msg,
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		return err
	}

	// Get language model from provider
	langModel, err := provider.LanguageModel(ctx, modelCfg.Model)
	if err != nil {
		msg := err.Error()
		result := PingResult{
			Provider: modelCfg.Provider,
			Model:    modelCfg.Model,
			Status:   "error",
			Error:    &msg,
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		return err
	}

	// Set up the ping request
	userPrompt := pingUserPrompt(customPrompt)
	systemPrompt := pingSystemPrompt

	// Create agent
	agent := fantasy.NewAgent(
		langModel,
		fantasy.WithSystemPrompt(systemPrompt),
		fantasy.WithMaxOutputTokens(1024),
	)

	// Pass reasoning effort to CLI providers via context.
	if modelCfg.ReasoningEffort != "" {
		ctx = context.WithValue(ctx, cliprovider.ReasoningEffortContextKey, modelCfg.ReasoningEffort)
	}
	if modelCfg.ServiceTier != "" {
		ctx = context.WithValue(ctx, cliprovider.ServiceTierContextKey, modelCfg.ServiceTier)
	}

	// Measure request time
	start := time.Now()

	// Stream the response
	streamCall := fantasy.AgentStreamCall{
		MaxRetries: &agentcall.ProviderMaxRetries,
		Prompt:     userPrompt,
	}

	resp, err := agent.Stream(ctx, streamCall)
	latency := time.Since(start).Milliseconds()

	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			result := PingResult{
				Provider:  modelCfg.Provider,
				Model:     modelCfg.Model,
				Effort:    modelCfg.ReasoningEffort,
				PeakHours: peakHoursLabel,
				Status:    "timeout",
				LatencyMs: latency,
				Error:     stringPtr("request timeout"),
			}
			if asJSON {
				return json.NewEncoder(os.Stdout).Encode(result)
			}
			printPingTextError(result, time.Time{})
			journal.ExitWithAudit(2)
			return nil
		}

		msg := err.Error()
		result := PingResult{
			Provider:  modelCfg.Provider,
			Model:     modelCfg.Model,
			Effort:    modelCfg.ReasoningEffort,
			PeakHours: peakHoursLabel,
			Status:    "error",
			LatencyMs: latency,
			Error:     &msg,
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		resetAt, _ := usage.QuotaLimitResetTime(err, time.Now())
		printPingTextError(result, resetAt)
		journal.ExitWithAudit(1)
		return nil
	}

	if resp == nil {
		msg := "no response from model"
		result := PingResult{
			Provider:  modelCfg.Provider,
			Model:     modelCfg.Model,
			Effort:    modelCfg.ReasoningEffort,
			PeakHours: peakHoursLabel,
			Status:    "error",
			LatencyMs: latency,
			Error:     &msg,
		}
		if asJSON {
			return json.NewEncoder(os.Stdout).Encode(result)
		}
		printPingTextError(result, time.Time{})
		journal.ExitWithAudit(1)
		return nil
	}

	response := resp.Response.Content.Text()

	// Get tokens from usage
	promptTokens := resp.Steps[len(resp.Steps)-1].Usage.InputTokens
	completionTokens := resp.Steps[len(resp.Steps)-1].Usage.OutputTokens

	// Determine status based on response.
	// CLI providers pipe through `claude` which injects its own system prompt
	// (CLAUDE.md, project context, etc.), so the model rarely echoes bare "OK".
	// For CLI we accept any non-empty reply as healthy.
	status := "ok"
	if response != "OK" {
		if providerCfg.Type == cliprovider.ProviderType {
			if strings.TrimSpace(response) == "" {
				status = "degraded"
			}
		} else {
			status = "degraded"
		}
	}

	// Build atom label
	atom := modelatoms.LookupAtomForModel(modelCfg)

	result := PingResult{
		Provider:         modelCfg.Provider,
		Model:            modelCfg.Model,
		Effort:           modelCfg.ReasoningEffort,
		Atom:             atom,
		PeakHours:        peakHoursLabel,
		Status:           status,
		LatencyMs:        latency,
		Response:         response,
		PromptTokens:     promptTokens,
		CompletionTokens: completionTokens,
		CostUSD:          0, // Cost calculation requires model pricing config
		Error:            nil,
	}

	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}

	// Text output
	if atom != "" {
		if modelCfg.ReasoningEffort != "" {
			fmt.Printf("provider:  %s / %s effort=%s   (atom: %s-%s)\n",
				modelCfg.Provider, modelCfg.Model, modelCfg.ReasoningEffort, atom, modelCfg.ReasoningEffort)
		} else {
			fmt.Printf("provider:  %s / %s   (atom: %s)\n",
				modelCfg.Provider, modelCfg.Model, atom)
		}
	} else {
		if modelCfg.ReasoningEffort != "" {
			fmt.Printf("provider:  %s / %s effort=%s\n",
				modelCfg.Provider, modelCfg.Model, modelCfg.ReasoningEffort)
		} else {
			fmt.Printf("provider:  %s / %s\n", modelCfg.Provider, modelCfg.Model)
		}
	}
	if peakHoursLabel != nil {
		fmt.Printf("peak_hours: %s\n", *peakHoursLabel)
	}
	fmt.Printf("status:    %s\n", status)
	printPingContext(store, modelCfg.Provider, modelCfg.Model)
	fmt.Printf("latency:   %dms\n", latency)
	fmt.Printf("response:  %s\n", response)
	if promptTokens > 0 || completionTokens > 0 {
		fmt.Printf("tokens:    %d in, %d out\n", promptTokens, completionTokens)
	}

	// Exit codes
	switch status {
	case "ok":
		return nil
	case "degraded":
		journal.ExitWithAudit(3)
	default:
		journal.ExitWithAudit(1)
	}
	return nil
}

// buildPingProvider builds the provider a ping talks to, wrapped so its
// model calls land in the heartbeat snapshot.
func buildPingProvider(ctx context.Context, store *config.ConfigStore, providerCfg config.ProviderConfig, modelCfg *config.SelectedModel, cwd string) (fantasy.Provider, error) {
	p, err := buildPingProviderRaw(ctx, store, providerCfg, modelCfg, cwd)
	if err != nil {
		return nil, err
	}
	return callbeat.NewHeartbeatProvider(p), nil
}

// buildPingProviderRaw constructs a provider for the ping request.
// Mirrors the coordinator's buildProvider logic.
func buildPingProviderRaw(ctx context.Context, store *config.ConfigStore, providerCfg config.ProviderConfig, modelCfg *config.SelectedModel, cwd string) (fantasy.Provider, error) {
	headers := maps.Clone(providerCfg.ExtraHeaders)
	if headers == nil {
		headers = make(map[string]string)
	}
	headers = modelkit.WithOpenCodeSessionHeader(providerCfg.ID, headers)

	// Handle special headers for anthropic thinking
	if providerCfg.Type == anthropic.Name && modelCfg.Think {
		if v, ok := headers["anthropic-beta"]; ok {
			headers["anthropic-beta"] = v + ",interleaved-thinking-2025-05-14"
		} else {
			headers["anthropic-beta"] = "interleaved-thinking-2025-05-14"
		}
	}

	apiKey, _ := store.Resolve(providerCfg.APIKey)
	baseURL, _ := store.Resolve(providerCfg.BaseURL)

	if providerCfg.ID == "openai-codex" {
		token := providerCfg.OAuthToken
		if token == nil {
			return nil, fmt.Errorf("OpenAI Codex requires `rush login openai-codex`")
		}
		if token.IsExpired() {
			if err := store.RefreshOAuthToken(ctx, config.ScopeGlobal, providerCfg.ID); err != nil {
				return nil, fmt.Errorf("refresh OpenAI Codex token: %w", err)
			}
			latest, ok := store.Config().Providers.Get(providerCfg.ID)
			if !ok || latest.OAuthToken == nil {
				return nil, fmt.Errorf("OpenAI Codex token is unavailable after refresh")
			}
			token = latest.OAuthToken
		}
		return codexprovider.New(nil, token)
	}
	switch providerCfg.Type {
	case openai.Name:
		opts := []openai.Option{
			openai.WithAPIKey(apiKey),
			openai.WithUseResponsesAPI(),
		}
		if len(headers) > 0 {
			opts = append(opts, openai.WithHeaders(headers))
		}
		if baseURL != "" {
			opts = append(opts, openai.WithBaseURL(baseURL))
		}
		return openai.New(opts...)

	case anthropic.Name:
		opts := []anthropic.Option{
			anthropic.WithAPIKey(apiKey),
		}
		if baseURL != "" {
			opts = append(opts, anthropic.WithBaseURL(baseURL))
		}
		if len(headers) > 0 {
			opts = append(opts, anthropic.WithHeaders(headers))
		}
		return anthropic.New(opts...)

	case openrouter.Name:
		opts := []openrouter.Option{
			openrouter.WithAPIKey(apiKey),
		}
		if len(headers) > 0 {
			opts = append(opts, openrouter.WithHeaders(headers))
		}
		return openrouter.New(opts...)

	case vercel.Name:
		opts := []vercel.Option{
			vercel.WithAPIKey(apiKey),
		}
		if len(headers) > 0 {
			opts = append(opts, vercel.WithHeaders(headers))
		}
		return vercel.New(opts...)

	case azure.Name:
		opts := []azure.Option{
			azure.WithBaseURL(baseURL),
			azure.WithAPIKey(apiKey),
			azure.WithUseResponsesAPI(),
		}
		if providerCfg.ExtraParams != nil {
			if apiVersion, ok := providerCfg.ExtraParams["apiVersion"]; ok {
				opts = append(opts, azure.WithAPIVersion(apiVersion))
			}
		}
		if len(headers) > 0 {
			opts = append(opts, azure.WithHeaders(headers))
		}
		return azure.New(opts...)

	case bedrock.Name:
		var opts []bedrock.Option
		if apiKey != "" {
			opts = append(opts, bedrock.WithAPIKey(apiKey))
		}
		if len(headers) > 0 {
			opts = append(opts, bedrock.WithHeaders(headers))
		}
		return bedrock.New(opts...)

	case google.Name:
		opts := []google.Option{
			google.WithBaseURL(baseURL),
			google.WithGeminiAPIKey(apiKey),
		}
		if len(headers) > 0 {
			opts = append(opts, google.WithHeaders(headers))
		}
		return google.New(opts...)

	case "google-vertex":
		opts := []google.Option{}
		if len(headers) > 0 {
			opts = append(opts, google.WithHeaders(headers))
		}
		if providerCfg.ExtraParams != nil {
			project := providerCfg.ExtraParams["project"]
			location := providerCfg.ExtraParams["location"]
			opts = append(opts, google.WithVertex(project, location))
		}
		return google.New(opts...)

	case openaicompat.Name, hyper.Name:
		if providerCfg.ID == hyper.Name {
			baseURL = hyper.BaseURL() + "/v1"
		}
		opts := []openaicompat.Option{
			openaicompat.WithBaseURL(baseURL),
			openaicompat.WithAPIKey(apiKey),
		}
		if len(headers) > 0 {
			opts = append(opts, openaicompat.WithHeaders(headers))
		}
		if providerCfg.ExtraBody != nil {
			for extraKey, extraValue := range providerCfg.ExtraBody {
				opts = append(opts, openaicompat.WithSDKOptions(openaisdk.WithJSONSet(extraKey, extraValue)))
			}
		}
		return openaicompat.New(opts...)

	case cliprovider.ProviderType:
		return cliprovider.New(cwd, store.Config().Options.DataDirectory, func() bool { return true }, nil, nil, nil), nil

	default:
		return nil, fmt.Errorf("provider type not supported: %q", providerCfg.Type)
	}
}

// printPingTextError renders a failed ping (timeout / stream error / empty
// response) for the human-readable output path. Without this the text mode
// silently exited non-zero — a rate-limit / quota error from the provider
// produced no message at all, the error was only ever emitted under --json.
// Goes to stderr so it doesn't pollute any stdout parsing of the OK path.
// When resetAt is non-zero (rate-limit error), the moment the limit window
// reopens is printed in local time so the user knows when to retry.
func printPingTextError(r PingResult, resetAt time.Time) {
	if r.Effort != "" {
		fmt.Fprintf(os.Stderr, "provider:  %s / %s effort=%s\n", r.Provider, r.Model, r.Effort)
	} else {
		fmt.Fprintf(os.Stderr, "provider:  %s / %s\n", r.Provider, r.Model)
	}
	fmt.Fprintf(os.Stderr, "status:    %s\n", r.Status)
	fmt.Fprintf(os.Stderr, "latency:   %dms\n", r.LatencyMs)
	if r.Error != nil {
		fmt.Fprintf(os.Stderr, "error:     %s\n", *r.Error)
	}
	if !resetAt.IsZero() {
		local := resetAt.Local()
		if in := time.Until(local).Round(time.Second); in > 0 {
			fmt.Fprintf(os.Stderr, "limit reset: %s (in %s)\n", local.Format("2006-01-02 15:04:05 -07:00"), usage.FormatResetDuration(in))
		} else {
			fmt.Fprintf(os.Stderr, "limit reset: %s\n", local.Format("2006-01-02 15:04:05 -07:00"))
		}
	}
}

// formatPeakHoursStatus renders a human-readable summary of a provider's
// peak-hours window for display. Returns "" when the window is nil (feature
// off) so callers can simply skip printing. `now` is taken as an argument
// for testability. This is display-only: it never influences whether the
// real network call is made.
func formatPeakHoursStatus(w *config.PeakHoursWindow, now time.Time) string {
	if w == nil {
		return ""
	}
	suffix := "not active"
	if w.InPeakHours(now) {
		suffix = "active now"
	}
	return fmt.Sprintf("%s-%s (%s)", w.Start, w.End, suffix)
}

func stringPtr(s string) *string {
	return &s
}

func printPingContext(store *config.ConfigStore, provider, model string) {
	fmt.Printf("context:   %s\n", pingContextLine(store, provider, model))
}

// pingContextLine renders the effective context window using the same
// resolver and source labels as `rush models context show` and state.
func pingContextLine(store *config.ConfigStore, provider, model string) string {
	window, source, _, err := store.ResolveModelContextWindow(provider, model)
	if err != nil || window <= 0 {
		return "unknown (no proactive trimming; set it with rush models context set)"
	}
	return fmt.Sprintf("%d tokens (%s)", window, config.ContextWindowSourceDetail(source, model))
}

// resolvePingModel parses --model's value into a config.SelectedModel for
// an ad-hoc, one-shot ping — entirely independent of persisted config.
// Accepts the same vocabulary as `rush models use`: atom short codes
// (glm5_turbo, oh, ox-high) and raw "provider/model[@effort]" syntax
// (zai/glm-5.3, zai/glm-5.3@max), both via the shared modelatoms.ParseAtomOrRaw.
//
// Unlike `rush models use`'s raw-form resolution (app.ResolveModel, which
// searches the provider's known catwalk catalog first and only falls back to
// an unverified passthrough — see findModels' doc comment in
// internal/app/provider.go), the raw-form resolveFunc here only checks that
// the PROVIDER prefix is configured — never the model id, and never warns.
// That's the entire point: letting an operator test-probe a model id the
// catalog doesn't know about yet (e.g. a just-announced model, not yet added
// as an atom) via a real API call. ping is inherently a one-shot,
// non-persisted probe, so there's no config drift to warn about the way
// there is for `rush models use`.
func resolvePingModel(cfg *config.Config, modelStr string) (config.SelectedModel, error) {
	resolve := func(modelPart string) (string, string, bool, error) {
		provider, modelID, ok := strings.Cut(modelPart, "/")
		if !ok || provider == "" || modelID == "" {
			return "", "", false, fmt.Errorf("%q is not a recognized atom and not \"provider/model\" — see `rush models list`", modelPart)
		}
		if _, ok := cfg.Providers.Get(provider); !ok {
			return "", "", false, fmt.Errorf("provider %q is not configured — see `rush providers list`", provider)
		}
		return provider, modelID, true, nil
	}
	sel, _, err := modelatoms.ParseAtomOrRaw(modelStr, resolve)
	return sel, err
}

// resolvePingRole maps a --role value to the model slot to ping. An empty
// role keeps the historical `rush ping` default (the smart model);
// any non-empty value goes through the shared resolveModelRole so ping and
// `rush run` accept exactly the same vocabulary and reject unknown values
// with identical wording.
func resolvePingRole(role string) (config.SelectedModelType, error) {
	if role == "" {
		return config.SelectedModelTypeSmart, nil
	}
	return resolveModelRole(role)
}

// resolvePingTarget extends resolvePingRole with the configured custom
// roles (`rush roles list`): a built-in slot name resolves to its slot, any
// other name that is a custom role resolves to that role's model as an
// ad-hoc selection (never written back), and anything else is rejected with
// the built-in vocabulary plus the configured custom role names.
func resolvePingTarget(cfg *config.Config, role string) (config.SelectedModelType, *config.SelectedModel, error) {
	modelType, err := resolvePingRole(role)
	if err == nil {
		return modelType, nil, nil
	}
	if custom, ok := cfg.Roles[role]; ok {
		sel := custom.SelectedModel
		return "", &sel, nil
	}
	names := slices.Sorted(maps.Keys(cfg.Roles))
	if len(names) == 0 {
		return "", nil, fmt.Errorf("--role: invalid value %q (allowed: smart, fast, worker, reviewer; no custom roles configured, see `rush roles set --help`)", role)
	}
	return "", nil, fmt.Errorf("--role: invalid value %q (allowed: smart, fast, worker, reviewer, or a custom role: %s)", role, strings.Join(names, ", "))
}

// resolveModelRole is a thin bridge to the modeluse seam (lane M2); the
// ping tests and pingResolveRole keep calling it in package cmd until the
// M3 band moves them.
func resolveModelRole(role string) (config.SelectedModelType, error) {
	return modeluse.ResolveModelRole(role)
}

const pingSystemPrompt = "You are a network liveness probe. Reply with exactly the word OK and nothing else."

// pingDefaultPrompt carries the instruction itself: CLI providers fold the
// system prompt into the user text beneath their own system prompt and the
// project's CLAUDE.md, and a bare "ping" there reads as an empty request.
const pingDefaultPrompt = "Liveness check: reply with exactly the word OK and nothing else."

func pingUserPrompt(custom string) string {
	if custom != "" {
		return custom
	}
	return pingDefaultPrompt
}

var newPingCmdOnce sync.Once

// NewPingCmd returns a fresh ping command from the registered template.
func NewPingCmd() *cobra.Command {
	newPingCmdOnce.Do(func() {
		pingCmd.Flags().Bool("json", false, "Emit JSON output instead of human-readable text")
		pingCmd.Flags().Duration("timeout", time.Minute, "Request timeout")
		pingCmd.Flags().String("prompt", "", "Custom user prompt (default: an instruction to reply OK)")
		pingCmd.Flags().String("role", "", "Which model slot or custom role to ping: smart (default) | fast | worker | reviewer (worker/reviewer are optional, set via `rush models use --worker/--reviewer`) | an exact custom role name from `rush roles list`")
		pingCmd.Flags().String("model", "", "Ping an ad-hoc model directly (atom short code or provider/model[@effort]) instead of a persisted slot — nothing is written to config. Mutually exclusive with --role.")

		pingFastCmd.Flags().Bool("json", false, "Emit JSON output instead of human-readable text")
		pingFastCmd.Flags().Duration("timeout", time.Minute, "Request timeout")
		pingFastCmd.Flags().String("prompt", "", "Custom user prompt (default: an instruction to reply OK)")
	})
	return cmdkit.DeepFreshCmd(pingCmd)
}

// NewPingFastCmd returns a fresh ping-fast command from the registered template.
func NewPingFastCmd() *cobra.Command {
	NewPingCmd()
	return cmdkit.DeepFreshCmd(pingFastCmd)
}
