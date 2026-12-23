package sessstate

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"sync"
	"text/tabwriter"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/app"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	cliout "github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit/out"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/spf13/cobra"
)

var sessionsCacheCmd = &cobra.Command{
	Use:   "cache [session-id]",
	Short: "Show prompt-cache effectiveness and token breakdown",
	Long: `Show token usage and prompt-cache effectiveness, per model or per day.

With a session id, reports that one session. With no argument, aggregates
across ALL sessions - use --since to bound the period and --by to choose the
grouping.

Token accounting is recorded per assistant message and split into three
DISJOINT classes, so the prompt size is their sum:

  INPUT   fresh tokens billed at the full input rate
  READ    tokens served from the provider's prompt cache (much cheaper)
  WRITE   tokens written INTO the cache (slightly dearer than plain input)

  HIT     read / (input + read + write)

These are provider token counters, not request-byte savings. Z.ai caching is
provider-managed: cached_tokens does not mean the client omitted prompt bytes.
Warm-to-cold transitions do not establish a cause; prefix/schema changes may
invalidate reuse, and expiry is only a possibility when a profile TTL is known.

Grouping is by the model that ACTUALLY PRODUCED each message, so a session
that switched models mid-conversation is split correctly across them. This is
what "rush sessions cost" cannot do: it groups by the session's current model
and its TOKENS column sums last-snapshot session counters rather than real
totals.

Two things this command deliberately refuses to do, because a confident wrong
number is worse than an absent one:

  * HIT prints "n/a", never 0%, when the provider does not report caching -
    a fabricated zero is indistinguishable from a genuine cache miss.
  * Every table states its COVERAGE when some messages have no usage
    recorded. Messages written before per-message tracking existed are
    excluded from the sums rather than counted as zero, and a ratio computed
    over a fraction of the data is never presented as the whole period's.

"--by day" prints no HIT column at all: a single day can span providers whose
cache visibility differs, and blending those into one ratio would mean
nothing. Use "--by model" when the hit rate is the question.

Rows whose usage was ESTIMATED (the provider sent none, so counts were derived
from message lengths) are flagged rather than blended in silently.

A recorded, non-estimated native row with zero cache-read tokens is AMBIGUOUS,
including historical rows: storage cannot distinguish an absent or null counter
from explicit zero. Its count is reported, and HIT is suppressed as n/a rather
than presenting the row as a measured zero.`,
	Example: `
# Cache effectiveness for one session (short hash works)
rush sessions cache a1b2c3d

# Across every session, grouped by the model that produced each message
rush sessions cache --by model

# Last week, day by day
rush sessions cache --since 7d --by day

# Machine-readable; cache_hit_ratio is null when it cannot be stated
rush sessions cache --since 30d --json | jq '.by_model[]'
  `,
	Args: cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return sessionsCacheCmdRun(cmd, args, cmdkit.SetupApp)
	},
}

var sessionsCacheFlagsOnce sync.Once

func NewSessionsCacheCmd(setup func(*cobra.Command) (*app.App, error)) *cobra.Command {
	sessionsCacheFlagsOnce.Do(func() {
		sessionsCacheCmd.Flags().Bool("json", false, "Emit JSON instead of a table")
		sessionsCacheCmd.Flags().String("since", "", "Only count messages newer than this: Go duration (30m, 24h), day suffix (7d), or a bare integer read as days. Aggregates across all sessions; omit the session argument.")
		sessionsCacheCmd.Flags().String("by", "", "Grouping for the cross-session view: model (default) or day")
	})
	cmd := cmdkit.DeepFreshCmd(sessionsCacheCmd)
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return sessionsCacheCmdRun(cmd, args, setup)
	}
	return cmd
}

// timeRange is the [since, until] window (Unix seconds) an aggregate covers.
// A zero-length --since means "everything ever recorded".
type timeRange struct {
	since int64
	until int64
}

func resolveTimeRange(sinceStr string) (timeRange, error) {
	r := timeRange{since: 0, until: math.MaxInt64}
	if sinceStr == "" {
		return r, nil
	}
	d, err := cmdkit.ParseSinceDuration(sinceStr)
	if err != nil {
		return timeRange{}, fmt.Errorf("--since: %w", err)
	}
	r.since = time.Now().Add(-d).Unix()
	return r, nil
}

// cacheRowJSON is the --json shape. Ratios are emitted as nullable so a
// consumer can tell "not applicable" from zero without re-deriving the rule.
type cacheRowJSON struct {
	Provider              string   `json:"provider"`
	Model                 string   `json:"model"`
	Messages              int64    `json:"messages"`
	Estimated             int64    `json:"estimated"`
	AmbiguousZeroReadRows int64    `json:"ambiguous_zero_read_rows"`
	InputTokens           int64    `json:"input_tokens"`
	CacheReadTokens       int64    `json:"cache_read_tokens"`
	CacheCreationTokens   int64    `json:"cache_creation_tokens"`
	OutputTokens          int64    `json:"output_tokens"`
	ReasoningTokens       int64    `json:"reasoning_tokens"`
	PromptTokens          int64    `json:"prompt_tokens"`
	TotalTokens           int64    `json:"total_tokens"`
	CostUSD               float64  `json:"cost_usd"`
	CacheSupport          string   `json:"cache_support"`
	CacheHitRatio         *float64 `json:"cache_hit_ratio"`
}

type cacheReportJSON struct {
	SessionID     string                 `json:"session_id"`
	ByModel       []cacheRowJSON         `json:"by_model"`
	Total         cacheRowJSON           `json:"total"`
	MissingUsage  int64                  `json:"messages_missing_usage"`
	Coverage      *float64               `json:"coverage"`
	Invalidations []cacheInvalidationRow `json:"cache_invalidations,omitempty"`
}

// cacheInvalidationRow is the --json shape for a detected warm->cold
// transition.
type cacheInvalidationRow struct {
	MessageID           string `json:"message_id"`
	CacheCreationTokens int64  `json:"cache_creation_tokens"`
	LikelyTTLExpiry     bool   `json:"likely_ttl_expiry"`
}

func ambiguousCount(u message.TokenUsage) int64 {
	if u.AmbiguousZeroReadRows > 0 {
		return u.AmbiguousZeroReadRows
	}
	if u.CacheReadAmbiguous {
		return 1
	}
	return 0
}

func toCacheRow(u message.TokenUsage, messages, estimated int64) cacheRowJSON {
	row := cacheRowJSON{
		Provider:              u.Provider,
		Model:                 u.Model,
		Messages:              messages,
		Estimated:             estimated,
		AmbiguousZeroReadRows: ambiguousCount(u),
		InputTokens:           u.InputTokens,
		CacheReadTokens:       u.CacheReadTokens,
		CacheCreationTokens:   u.CacheCreationTokens,
		OutputTokens:          u.OutputTokens,
		ReasoningTokens:       u.ReasoningTokens,
		PromptTokens:          u.PromptTokens(),
		TotalTokens:           u.TotalTokens,
		CostUSD:               u.CostUSD,
		CacheSupport:          string(u.CacheSupport),
	}
	if ratio, ok := u.CacheHitRatio(); ok {
		row.CacheHitRatio = &ratio
	}
	return row
}

func ambiguousReportCount(report message.UsageReport) int64 {
	var n int64
	for _, row := range report.ByModel {
		n += row.AmbiguousZeroReadRows
	}
	return n
}

func sessionsCacheCmdRun(cmd *cobra.Command, args []string, setup func(*cobra.Command) (*app.App, error)) error {
	asJSON, _ := cmd.Flags().GetBool("json")
	sinceStr, _ := cmd.Flags().GetString("since")
	by, _ := cmd.Flags().GetString("by")

	a, err := setup(cmd)
	if err != nil {
		return err
	}
	defer a.Shutdown()

	ctx := cmd.Context()

	rng, err := resolveTimeRange(sinceStr)
	if err != nil {
		return err
	}

	// With no session argument this reports across ALL sessions for the
	// window rather than opening the interactive picker: "how is the cache
	// doing lately" is a fleet question, and forcing a per-session pick would
	// make the period flags unreachable.
	if len(args) == 0 {
		switch by {
		case "day":
			return cacheByDay(ctx, a, rng, asJSON, cmd.ErrOrStderr())
		case "model", "":
			return cacheByModel(ctx, a, rng, asJSON, cmd.ErrOrStderr())
		default:
			return fmt.Errorf("--by: unknown grouping %q (want model or day)", by)
		}
	}

	if sinceStr != "" || by != "" {
		return fmt.Errorf("--since/--by aggregate across sessions; drop the session argument to use them")
	}

	sess, err := cmdkit.ResolveSessionID(ctx, a.Sessions, args[0])
	if err != nil {
		return err
	}
	sessionID := sess.ID

	report, err := a.Messages.UsageBySession(ctx, sessionID)
	if err != nil {
		return err
	}

	// Largest prompt first: that is the row whose cache behaviour actually
	// moves the bill.
	sort.Slice(report.ByModel, func(i, j int) bool {
		return report.ByModel[i].Usage.PromptTokens() > report.ByModel[j].Usage.PromptTokens()
	})

	msgs, err := a.Messages.List(ctx, sessionID)
	if err != nil {
		return err
	}
	invalidations := detectCacheInvalidations(msgs)

	if asJSON {
		return renderCacheJSON(sessionID, report, invalidations)
	}
	return renderCacheText(sessionID, report, invalidations)
}

// cacheInvalidation is a warm->cold transition: the previous turn read a
// well-warmed cache and this one suddenly wrote from scratch. That is either
// the signature of something upstream changing the prompt prefix, or simply
// the provider's cache TTL expiring after a normal idle gap — see
// LikelyTTLExpiry.
type cacheInvalidation struct {
	MessageID           string
	CacheCreationTokens int64
	// LikelyTTLExpiry is a timing heuristic using a known profile TTL, not
	// a measured cause. False also covers providers with unknown TTL.
	LikelyTTLExpiry bool
}

// warmCacheFloor is the minimum prior CacheReadTokens for a measurable
// previous read to be considered by cold-transition detection. A zero read
// qualifies only if it is unambiguous and reportable.
const warmCacheFloor = 2048

// Zero means unknown; an implicit cache must not inherit another provider's TTL.
func likelyTTLExpiryThresholdFor(ttlFor func(string) time.Duration, provider string) time.Duration {
	return max(ttlFor(provider), 0)
}

// detectCacheInvalidations walks a session's messages in order and flags
// turns where a warm cache (prev read >= warmCacheFloor) has an unambiguous,
// reportable zero read but writes something, on a native-cache provider.
// Under current stored data, native zero reads are always ambiguous, so they
// never reach cold-transition detection. CacheSupportNative gates out
// implicit-cache providers, whose noisy CacheReadTokens would false-positive
// on every turn.
//
// Two kinds of in-between message are handled differently, and confusing
// them is exactly how phantom invalidations happen:
//
//   - user/tool messages (nil usage) sit between real turns in every
//     session; they are skipped and the baseline is KEPT.
//   - an assistant turn with usage whose cache data is non-native
//     (unknown or estimated — the provider was silent about caching, or
//     the numbers were synthesized from message lengths), or whose native
//     zero read is ambiguous, RESETS the baseline. Whatever the cache did
//     across that turn cannot establish a cold transition, so comparing a
//     later native turn against the pre-gap warm baseline would fabricate
//     an invalidation. It re-warms from the next measurable native read.
//
// A provider/model switch is also excluded: that legitimately cold-starts
// a different cache.
func detectCacheInvalidations(msgs []message.Message) []cacheInvalidation {
	return detectCacheInvalidationsWithLookup(msgs, provauth.PromptCacheTTL)
}

// detectCacheInvalidationsWithLookup is detectCacheInvalidations with the
// per-provider TTL lookup injected, so tests can prove the classification
// consults the provider's real profile TTL instead of a hardcoded constant.
func detectCacheInvalidationsWithLookup(msgs []message.Message, ttlFor func(string) time.Duration) []cacheInvalidation {
	var out []cacheInvalidation
	var prev *message.TokenUsage
	var prevCreatedAt int64
	for _, m := range msgs {
		u := m.Usage
		if u == nil {
			// Not an assistant turn (user/tool/system): skip, keep the
			// baseline.
			continue
		}
		if u.CacheSupport != message.CacheSupportNative || u.CacheReadAmbiguous {
			// An assistant turn whose cache numbers are unknown, estimated, or
			// native-zero ambiguous: reset the baseline because cache behavior
			// across that turn cannot establish a cold transition.
			prev = nil
			prevCreatedAt = 0
			continue
		}
		if prev != nil && prev.CacheReadTokens >= warmCacheFloor &&
			u.CacheReadTokens == 0 && u.CacheCreationTokens > 0 &&
			prev.Provider == u.Provider && prev.Model == u.Model {
			gap := time.Duration(m.CreatedAt-prevCreatedAt) * time.Second
			ttl := likelyTTLExpiryThresholdFor(ttlFor, u.Provider)
			out = append(out, cacheInvalidation{
				MessageID:           m.ID,
				CacheCreationTokens: u.CacheCreationTokens,
				LikelyTTLExpiry:     ttl > 0 && gap >= ttl,
			})
		}
		prev = u
		prevCreatedAt = m.CreatedAt
	}
	return out
}

func renderCacheJSON(sessionID string, report message.UsageReport, invalidations []cacheInvalidation) error {
	out := cacheReportJSON{
		SessionID:    sessionID,
		ByModel:      make([]cacheRowJSON, 0, len(report.ByModel)),
		Total:        toCacheRow(report.Total(), report.Messages(), 0),
		MissingUsage: report.MissingUsage,
	}
	for _, m := range report.ByModel {
		out.ByModel = append(out.ByModel, toCacheRow(m.Usage, m.Messages, m.Estimated))
	}
	if cov, ok := report.Coverage(); ok {
		out.Coverage = &cov
	}
	for _, inv := range invalidations {
		out.Invalidations = append(out.Invalidations, cacheInvalidationRow(inv))
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func renderCacheText(sessionID string, report message.UsageReport, invalidations []cacheInvalidation) error {
	if len(report.ByModel) == 0 {
		// sessionID is empty for the cross-session period views.
		if sessionID == "" {
			fmt.Println("No token usage recorded in this period.")
		} else {
			fmt.Printf("No token usage recorded for session %s.\n", cliout.Short(sessionID))
		}
		if report.MissingUsage > 0 {
			fmt.Printf("%d assistant message(s) predate per-message usage tracking.\n", report.MissingUsage)
		}
		return nil
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "MODEL\tMSGS\tINPUT\tREAD\tWRITE\tOUTPUT\tHIT\tAMBIGUOUS READS\tCOST")

	for _, m := range report.ByModel {
		fmt.Fprintf(w, "%s\t%d\t%s\t%s\t%s\t%s\t%s\t%d\t$%.4f\n",
			modelLabel(m.Usage),
			m.Messages,
			sesskit.FormatInt64(m.Usage.InputTokens),
			sesskit.FormatInt64(m.Usage.CacheReadTokens),
			sesskit.FormatInt64(m.Usage.CacheCreationTokens),
			sesskit.FormatInt64(m.Usage.OutputTokens),
			formatHitRatio(m.Usage),
			m.AmbiguousZeroReadRows,
			m.Usage.CostUSD,
		)
	}

	total := report.Total()
	fmt.Fprintf(w, "TOTAL\t%d\t%s\t%s\t%s\t%s\t%s\t%d\t$%.4f\n",
		report.Messages(),
		sesskit.FormatInt64(total.InputTokens),
		sesskit.FormatInt64(total.CacheReadTokens),
		sesskit.FormatInt64(total.CacheCreationTokens),
		sesskit.FormatInt64(total.OutputTokens),
		formatHitRatio(total),
		ambiguousReportCount(report),
		total.CostUSD,
	)
	if err := w.Flush(); err != nil {
		return err
	}

	// State what the numbers were computed over. A cache ratio derived from a
	// fraction of the session must never be presented as the session's.
	if cov, ok := report.Coverage(); ok && report.MissingUsage > 0 {
		fmt.Printf("\nCoverage: %d of %d assistant messages have usage recorded (%.0f%%);\n",
			report.Messages(), report.Messages()+report.MissingUsage, cov*100)
		fmt.Printf("%d predate per-message usage tracking and are excluded above.\n", report.MissingUsage)
	}

	var estimated int64
	for _, m := range report.ByModel {
		estimated += m.Estimated
	}
	if estimated > 0 {
		fmt.Printf("\n%d message(s) have ESTIMATED usage (the provider sent none;\n", estimated)
		fmt.Printf("counts were derived from message lengths and are approximate).\n")
	}

	// Usage counters identify a transition, not its cause.
	for _, inv := range invalidations {
		if inv.LikelyTTLExpiry {
			fmt.Printf("\ncache warm-to-cold: message %s re-wrote %s tokens; gap exceeds the known profile TTL (expiry is possible, not proven).\n",
				cliout.Short(inv.MessageID), sesskit.FormatInt64(inv.CacheCreationTokens))
			continue
		}
		fmt.Printf("\ncache warm-to-cold: message %s re-wrote %s tokens; cause unknown (prefix/schema changes may invalidate reuse).\n",
			cliout.Short(inv.MessageID), sesskit.FormatInt64(inv.CacheCreationTokens))
	}

	return nil
}

// modelLabel renders provider/model, falling back gracefully when a row
// predates provenance being recorded.
//
// Rows are grouped by (provider, model, cache_support), so ONE model can
// legitimately produce two rows: the messages whose cache numbers are real,
// and those recorded without cache visibility (a provider that doesn't report
// it, or estimated usage). Merging them would force the whole model's hit rate
// to "n/a" and hide a genuine measurement, so they stay split — but the split
// needs to be visible, otherwise the same model appearing twice just looks
// like a bug.
func modelLabel(u message.TokenUsage) string {
	var name string
	switch {
	case u.Provider != "" && u.Model != "":
		name = u.Provider + "/" + u.Model
	case u.Model != "":
		name = u.Model
	case u.Provider != "":
		name = u.Provider
	default:
		name = "(unknown)"
	}
	if u.CacheSupport != message.CacheSupportNative {
		name += " (no cache data)"
	}
	return name
}

// formatHitRatio prints the cache-hit share, or "n/a" when the provider does
// not report caching. Never prints 0% for an unanswerable case.
func formatHitRatio(u message.TokenUsage) string {
	ratio, ok := u.CacheHitRatio()
	if !ok {
		return "n/a"
	}
	return fmt.Sprintf("%.1f%%", ratio*100)
}

// ── Cross-session period views ───────────────────────────────────────────────

func cacheByModel(ctx context.Context, a *app.App, rng timeRange, asJSON bool, warn io.Writer) error {
	report, err := a.Messages.UsageByModelInRange(ctx, rng.since, rng.until)
	if err = sesskit.WarnIncomplete(warn, err); err != nil {
		return err
	}
	sort.Slice(report.ByModel, func(i, j int) bool {
		return report.ByModel[i].Usage.PromptTokens() > report.ByModel[j].Usage.PromptTokens()
	})
	if asJSON {
		return renderCacheJSON("", report, nil)
	}
	return renderCacheText("", report, nil)
}

// dayRowJSON is the --by day --json shape. CacheHitRatio is intentionally
// absent: a day bucket spans models whose cache visibility differs, so a
// blended ratio would be meaningless (see message.UsageByDayInRange).
type dayRowJSON struct {
	Day                   string  `json:"day"`
	Messages              int64   `json:"messages"`
	Estimated             int64   `json:"estimated"`
	InputTokens           int64   `json:"input_tokens"`
	CacheReadTokens       int64   `json:"cache_read_tokens"`
	CacheCreationTokens   int64   `json:"cache_creation_tokens"`
	OutputTokens          int64   `json:"output_tokens"`
	AmbiguousZeroReadRows int64   `json:"ambiguous_zero_read_rows"`
	CostUSD               float64 `json:"cost_usd"`
}

func renderByDayText(days []message.DayUsage) string {
	var output bytes.Buffer
	if len(days) == 0 {
		return "(no token usage recorded in this period)\n"
	}
	w := tabwriter.NewWriter(&output, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "DAY	MSGS	INPUT	READ	WRITE	OUTPUT	AMBIGUOUS READS	COST")
	var total message.TokenUsage
	var msgs, ambiguous int64
	for _, d := range days {
		fmt.Fprintf(w, "%s	%d	%s	%s	%s	%s	%d	$%.4f\n",
			d.Day, d.Messages,
			sesskit.FormatInt64(d.Usage.InputTokens),
			sesskit.FormatInt64(d.Usage.CacheReadTokens),
			sesskit.FormatInt64(d.Usage.CacheCreationTokens),
			sesskit.FormatInt64(d.Usage.OutputTokens),
			d.AmbiguousZeroReadRows,
			d.Usage.CostUSD)
		total = total.Add(d.Usage)
		msgs += d.Messages
		ambiguous += d.AmbiguousZeroReadRows
	}
	fmt.Fprintf(w, "TOTAL	%d	%s	%s	%s	%s	%d	$%.4f\n",
		msgs,
		sesskit.FormatInt64(total.InputTokens),
		sesskit.FormatInt64(total.CacheReadTokens),
		sesskit.FormatInt64(total.CacheCreationTokens),
		sesskit.FormatInt64(total.OutputTokens),
		ambiguous,
		total.CostUSD)
	if err := w.Flush(); err != nil {
		return fmt.Sprintf("render error: %v", err)
	}
	return output.String()
}

func cacheByDay(ctx context.Context, a *app.App, rng timeRange, asJSON bool, warn io.Writer) error {
	days, err := a.Messages.UsageByDayInRange(ctx, rng.since, rng.until)
	if err = sesskit.WarnIncomplete(warn, err); err != nil {
		return err
	}
	if asJSON {
		rows := make([]dayRowJSON, 0, len(days))
		for _, d := range days {
			rows = append(rows, dayRowJSON{
				Day: d.Day, Messages: d.Messages, Estimated: d.Estimated,
				InputTokens: d.Usage.InputTokens, CacheReadTokens: d.Usage.CacheReadTokens,
				CacheCreationTokens: d.Usage.CacheCreationTokens, OutputTokens: d.Usage.OutputTokens,
				AmbiguousZeroReadRows: d.AmbiguousZeroReadRows, CostUSD: d.Usage.CostUSD,
			})
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	}
	fmt.Print(renderByDayText(days))
	if len(days) > 0 {
		fmt.Println("\n(no hit% per day: a day can span providers whose cache reporting differs;")
		fmt.Println("use --by model for cache-hit rates)")
	}
	return nil
}
