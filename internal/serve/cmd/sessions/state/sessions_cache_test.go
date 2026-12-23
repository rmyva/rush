package sessstate

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/PHPCraftdream/rush/internal/agent/runtime/policy/provauth"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdtest"
	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/message"
	"github.com/stretchr/testify/require"
)

// backdateMessage sets a message's created_at directly in the DB (stored in
// seconds), since the public message.Service API always stamps "now" and
// exposes no way to inject an artificial timestamp for tests.
func backdateMessage(t *testing.T, conn *sql.DB, messageID string, age time.Duration) {
	t.Helper()
	createdAt := time.Now().Add(-age).Unix()
	_, err := conn.ExecContext(t.Context(), "UPDATE messages SET created_at = ? WHERE id = ?", createdAt, messageID)
	require.NoError(t, err)
}

// mkAssistant creates an assistant message with the given usage.
func mkAssistant(t *testing.T, ctx context.Context, m message.Service, sessionID, text string, usage message.TokenUsage) message.Message {
	t.Helper()
	msg, err := m.Create(ctx, sessionID, message.CreateMessageParams{
		Role:  message.Assistant,
		Parts: []message.ContentPart{message.TextContent{Text: text}},
	})
	require.NoError(t, err)
	require.NoError(t, m.SetUsage(ctx, msg.SessionID, msg.ID, usage))
	return msg
}

// mkNoUsage creates a user/tool message that never gets a TokenUsage - this
// is what real interleaving between assistant turns looks like.
func mkNoUsage(t *testing.T, ctx context.Context, m message.Service, sessionID string, role message.MessageRole, text string) message.Message {
	t.Helper()
	msg, err := m.Create(ctx, sessionID, message.CreateMessageParams{
		Role:  role,
		Parts: []message.ContentPart{message.TextContent{Text: text}},
	})
	require.NoError(t, err)
	return msg
}

func TestByDayAmbiguousTotalTextCount(t *testing.T) {
	var output bytes.Buffer
	output.WriteString(renderByDayText([]message.DayUsage{{
		Day: "2026-01-02", Messages: 4, AmbiguousZeroReadRows: 3,
		Usage: message.TokenUsage{InputTokens: 100, CacheReadTokens: 20, CacheCreationTokens: 5, OutputTokens: 7, CostUSD: 0.25},
	}}))
	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	require.Len(t, lines, 3)
	require.Contains(t, lines[0], "AMBIGUOUS READS")
	columns := strings.Fields(lines[2])
	require.Len(t, columns, 8)
	require.Equal(t, "TOTAL", columns[0])
	require.Equal(t, "3", columns[6])
}

func TestCacheAmbiguousJSONCountIncludesAllContributors(t *testing.T) {
	u := message.TokenUsage{
		InputTokens:           100,
		CacheSupport:          message.CacheSupportNative,
		CacheReadAmbiguous:    true,
		AmbiguousZeroReadRows: 3,
	}
	row := toCacheRow(u, 4, 0)
	require.Equal(t, int64(3), row.AmbiguousZeroReadRows)
	report := message.UsageReport{ByModel: []message.ModelUsage{{
		Messages: 4, AmbiguousZeroReadRows: 3, Usage: u,
	}}}
	require.Equal(t, int64(3), ambiguousReportCount(report))
	total := report.Total()
	require.Equal(t, int64(3), total.AmbiguousZeroReadRows)
	jsonTotal := toCacheRow(total, report.Messages(), 0)
	require.Equal(t, int64(3), jsonTotal.AmbiguousZeroReadRows)
}

func TestDirectMessageReadAndAggregateLabelNativeZeroAmbiguous(t *testing.T) {
	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()
	sess, err := s.Create(ctx, "native zero ambiguity")
	require.NoError(t, err)
	zero := mkAssistant(t, ctx, m, sess.ID, "zero", message.TokenUsage{
		InputTokens: 100, OutputTokens: 2, TotalTokens: 102,
		Provider: "codex", Model: "model-a", CacheSupport: message.CacheSupportNative,
	})
	mkAssistant(t, ctx, m, sess.ID, "positive", message.TokenUsage{
		InputTokens: 50, CacheReadTokens: 50, OutputTokens: 2, TotalTokens: 102,
		Provider: "codex", Model: "model-a", CacheSupport: message.CacheSupportNative,
	})
	stored, err := m.Get(ctx, zero.SessionID, zero.ID)
	require.NoError(t, err)
	require.True(t, stored.Usage.CacheReadAmbiguous)
	report, err := m.UsageBySession(ctx, sess.ID)
	require.NoError(t, err)
	require.Len(t, report.ByModel, 1)
	row := report.ByModel[0]
	require.Equal(t, int64(1), row.AmbiguousZeroReadRows)
	require.Equal(t, int64(150), row.Usage.InputTokens)
	require.Equal(t, int64(50), row.Usage.CacheReadTokens)
	require.Equal(t, int64(4), row.Usage.OutputTokens)
	require.Equal(t, int64(204), row.Usage.TotalTokens)
	require.False(t, func() bool { _, ok := row.Usage.CacheHitRatio(); return ok }())
	byDay, err := m.UsageByDayInRange(ctx, 0, time.Now().Add(time.Hour).Unix())
	require.NoError(t, err)
	require.NotEmpty(t, byDay)
	require.Equal(t, int64(1), byDay[0].AmbiguousZeroReadRows)
}

func TestDetectCacheInvalidations_AmbiguousNativeZeroDoesNotFlag(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "warm to cold")
	require.NoError(t, err)

	mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
	mkNoUsage(t, ctx, m, sess.ID, message.User, "next question")
	ambiguous := mkAssistant(t, ctx, m, sess.ID, "ambiguous zero", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "native zero-read is ambiguous, not a measured cold transition")
	stored, err := m.Get(ctx, ambiguous.SessionID, ambiguous.ID)
	require.NoError(t, err)
	require.True(t, stored.Usage.CacheReadAmbiguous)
}

func TestDetectCacheInvalidations_AmbiguousNativeZeroCannotProveCold(t *testing.T) {
	t.Parallel()

	_, q := cmdtest.NewTestDB(t)
	m := message.NewService(q)
	ctx := context.Background()
	const sessionID = "warm-ambiguous-zero-native-zero"

	mkAssistant(t, ctx, m, sessionID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	ambiguous := mkAssistant(t, ctx, m, sessionID, "ambiguous zero", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	mkAssistant(t, ctx, m, sessionID, "native zero after ambiguous zero", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 3000, TotalTokens: 3010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})

	stored, err := m.Get(ctx, ambiguous.SessionID, ambiguous.ID)
	require.NoError(t, err)
	require.True(t, stored.Usage.CacheReadAmbiguous)
	msgs, err := m.List(ctx, sessionID)
	require.NoError(t, err)
	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "ambiguous zero read must reset the baseline and cannot be classified as cold or as a cause")
	// A positive read establishes a measurable warm point, but the next native
	// zero remains ambiguous and cannot be proven cold.
	mkAssistant(t, ctx, m, sessionID, "warm again", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	mkAssistant(t, ctx, m, sessionID, "native zero after warm", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 2000, TotalTokens: 2010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	msgs, err = m.List(ctx, sessionID)
	require.NoError(t, err)
	got = detectCacheInvalidations(msgs)
	require.Empty(t, got, "a native zero remains ambiguous even after a measurable positive-read baseline")
}

// model/provider switch is never flagged: switching legitimately cold-starts
// a different cache and is not an invalidation.
func TestDetectCacheInvalidations_ModelSwitchNotFlagged(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "model switch")
	require.NoError(t, err)

	mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude-a", CacheSupport: message.CacheSupportNative,
	})
	mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
	mkNoUsage(t, ctx, m, sess.ID, message.User, "next question")
	mkAssistant(t, ctx, m, sess.ID, "cold", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "anthropic", Model: "claude-b", CacheSupport: message.CacheSupportNative,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "a model switch must never be flagged as a cache invalidation")
}

// TestDetectCacheInvalidations_IgnoresNonNativeCacheSupport proves the gate:
// implicit-cache providers report noisy CacheReadTokens and must never
// false-positive just because CacheSupport isn't native.
func TestDetectCacheInvalidations_IgnoresNonNativeCacheSupport(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "not native")
	require.NoError(t, err)

	mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "some-implicit", Model: "m", CacheSupport: message.CacheSupportNone,
	})
	mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
	mkNoUsage(t, ctx, m, sess.ID, message.User, "next question")
	mkAssistant(t, ctx, m, sess.ID, "cold", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "some-implicit", Model: "m", CacheSupport: message.CacheSupportNone,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "non-native cache support must never be flagged, even with the same token pattern")
}

// TestDetectCacheInvalidations_ShortGapNativeZeroIsAmbiguous proves that a
// native zero-read row cannot establish a cold transition, even after a warm
// read and a short gap. The stored zero is ambiguous, not evidence of a miss.
func TestDetectCacheInvalidations_ShortGapNativeZeroIsAmbiguous(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "short gap")
	require.NoError(t, err)

	mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
	cold := mkAssistant(t, ctx, m, sess.ID, "cold", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "native zero-read is ambiguous and cannot support invalidation or TTL attribution")
	_ = cold
}

// TestDetectCacheInvalidations_LongGapNativeZeroIsAmbiguous proves that even
// a gap past a provider TTL cannot attribute a native zero-read row to expiry:
// the stored zero is ambiguous, not evidence of a cold cache.
func TestDetectCacheInvalidations_LongGapNativeZeroIsAmbiguous(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "long gap")
	require.NoError(t, err)

	warm := mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	backdateMessage(t, conn, warm.ID, 10*time.Minute)
	mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
	cold := mkAssistant(t, ctx, m, sess.ID, "cold", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "native zero-read is ambiguous and cannot support invalidation or TTL attribution")
	_ = cold
}

// TestDetectCacheInvalidations_BelowFloorIsNotFlagged confirms the 2048
// floor: a session that was never meaningfully warm must not be reported as
// an invalidation.
func TestDetectCacheInvalidations_BelowFloorIsNotFlagged(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "never warm")
	require.NoError(t, err)

	mkAssistant(t, ctx, m, sess.ID, "first", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 100, TotalTokens: 110,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
	mkNoUsage(t, ctx, m, sess.ID, message.User, "next question")
	mkAssistant(t, ctx, m, sess.ID, "second", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 200, TotalTokens: 210,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got, "a prior read below the warm floor must not count as an invalidation")
}

// TestDetectCacheInvalidations_UnknownUsageTurnResetsBaseline proves the
// phantom-invalidations defect: a warm-native -> unknown-usage ->
// cold-native sequence must NOT be reported as an invalidation. Comparing
// the cold turn against the pre-gap warm baseline, as though the
// unknown-usage assistant turn in between were not there, manufactures an
// invalidation out of a gap the detector cannot actually see across. The
// baseline must reset on the unknown turn, so nothing is reported until the
// detector re-warms from a later measured native turn.
func TestDetectCacheInvalidations_UnknownUsageTurnResetsBaseline(t *testing.T) {
	t.Parallel()

	conn, q := cmdtest.NewTestDB(t)
	s := session.NewService(q, conn)
	m := message.NewService(q)
	ctx := context.Background()

	sess, err := s.Create(ctx, "unknown usage between")
	require.NoError(t, err)

	mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
		InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})
	// An assistant turn whose usage was ESTIMATED (provider sent none), the
	// exact shape internal/agent persists with CacheSupportNone — see
	// usage_record.go's estimated override.
	mkAssistant(t, ctx, m, sess.ID, "estimated", message.TokenUsage{
		InputTokens: 500, TotalTokens: 600,
		Provider: "anthropic", Model: "claude",
		CacheSupport: message.CacheSupportNone, Estimated: true,
	})
	mkAssistant(t, ctx, m, sess.ID, "cold", message.TokenUsage{
		InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
		Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
	})

	msgs, err := m.List(ctx, sess.ID)
	require.NoError(t, err)

	got := detectCacheInvalidations(msgs)
	require.Empty(t, got,
		"an unknown-usage turn between two native turns must not manufacture a phantom invalidation")
}

// TestDetectCacheInvalidations_TTLDoesNotAttributeAmbiguousNativeZero proves
// that TTL lookup cannot classify native zero-read rows: without positive cold
// cache evidence, neither expiry nor a genuine invalidation is observable.
func TestDetectCacheInvalidations_TTLDoesNotAttributeAmbiguousNativeZero(t *testing.T) {
	t.Parallel()

	// The profile TTL remains known, but cannot resolve whether a persisted
	// native zero-read counter was absent or explicitly zero.
	require.Equal(t, 5*time.Minute, provauth.PromptCacheTTL("anthropic"))

	setup := func(t *testing.T) []message.Message {
		conn, q := cmdtest.NewTestDB(t)
		s := session.NewService(q, conn)
		m := message.NewService(q)
		ctx := context.Background()

		sess, err := s.Create(ctx, "ttl threshold")
		require.NoError(t, err)

		warm := mkAssistant(t, ctx, m, sess.ID, "warm", message.TokenUsage{
			InputTokens: 10, CacheReadTokens: 5000, TotalTokens: 5010,
			Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
		})
		backdateMessage(t, conn, warm.ID, 6*time.Minute)
		mkNoUsage(t, ctx, m, sess.ID, message.Tool, "tool_result")
		mkAssistant(t, ctx, m, sess.ID, "cold", message.TokenUsage{
			InputTokens: 10, CacheCreationTokens: 4000, TotalTokens: 4010,
			Provider: "anthropic", Model: "claude", CacheSupport: message.CacheSupportNative,
		})

		msgs, err := m.List(ctx, sess.ID)
		require.NoError(t, err)
		return msgs
	}

	t.Run("TTL cannot classify ambiguous zero read", func(t *testing.T) {
		t.Parallel()
		for _, ttl := range []time.Duration{time.Minute, 10 * time.Minute, 0} {
			got := detectCacheInvalidationsWithLookup(setup(t), func(string) time.Duration {
				return ttl
			})
			require.Empty(t, got, "native zero-read is ambiguous regardless of provider TTL")
		}
	})
}
