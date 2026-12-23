package reports

// `rush stats` over the shared store and every tree database.

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// statsPart is one database's stats with what its average is made of.
type statsPart struct {
	stats                  *Stats
	responses, respSeconds int64
}

func gatherStatsPart(ctx context.Context, conn *sql.DB) (statsPart, error) {
	var part statsPart
	var err error
	if part.stats, err = gatherStats(ctx, conn); err != nil {
		return part, err
	}
	err = conn.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(finished_at - created_at), 0) FROM messages
WHERE role = 'assistant' AND finished_at IS NOT NULL AND finished_at > created_at`).Scan(&part.responses, &part.respSeconds)
	if err != nil {
		return part, fmt.Errorf("get response times: %w", err)
	}
	return part, nil
}

// gatherAllStats merges every database. unread is why trees are missing.
func gatherAllStats(ctx context.Context, shared *sql.DB, dataDir string) (stats *Stats, unread, err error) {
	first, err := gatherStatsPart(ctx, shared)
	if err != nil {
		return nil, nil, err
	}
	parts := []statsPart{first}
	tree := treestore.OpenReadOnly(ctx, dataDir)
	defer func() { _ = tree.Close() }()
	err = tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		part, err := gatherStatsPart(ctx, conns.Read)
		if err == nil {
			parts = append(parts, part)
		}
		return err
	})
	if treestore.IsUnreadable(err) {
		unread, err = err, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return mergeStats(parts), unread, nil
}

// mergeStats sums the parts. Averages are recomputed from their sums and
// counts: an average of averages would weigh every database alike.
func mergeStats(parts []statsPart) *Stats {
	out := &Stats{GeneratedAt: parts[0].stats.GeneratedAt}
	var responses, respSeconds int64
	for _, part := range parts {
		s := part.stats
		responses += part.responses
		respSeconds += part.respSeconds
		out.Total.TotalSessions += s.Total.TotalSessions
		out.Total.TotalPromptTokens += s.Total.TotalPromptTokens
		out.Total.TotalCompletionTokens += s.Total.TotalCompletionTokens
		out.Total.TotalTokens += s.Total.TotalTokens
		out.Total.TotalCost += s.Total.TotalCost
		out.Total.TotalMessages += s.Total.TotalMessages
		out.UsageByDay = append(out.UsageByDay, s.UsageByDay...)
		out.UsageByModel = append(out.UsageByModel, s.UsageByModel...)
		out.UsageByHour = append(out.UsageByHour, s.UsageByHour...)
		out.UsageByDayOfWeek = append(out.UsageByDayOfWeek, s.UsageByDayOfWeek...)
		out.RecentActivity = append(out.RecentActivity, s.RecentActivity...)
		out.ToolUsage = append(out.ToolUsage, s.ToolUsage...)
		out.HourDayHeatmap = append(out.HourDayHeatmap, s.HourDayHeatmap...)
	}
	if n := out.Total.TotalSessions; n > 0 {
		out.Total.AvgTokensPerSession = float64(out.Total.TotalTokens) / float64(n)
		out.Total.AvgMessagesPerSession = float64(out.Total.TotalMessages) / float64(n)
	}
	if responses > 0 {
		// Whole seconds, as the single-database query casts them.
		out.AvgResponseTimeMs = float64(respSeconds/responses) * 1000
	}

	out.UsageByDay = fold(out.UsageByDay,
		func(a, b DailyUsage) int { return strings.Compare(b.Day, a.Day) },
		func(sum *DailyUsage, d DailyUsage) {
			sum.PromptTokens += d.PromptTokens
			sum.CompletionTokens += d.CompletionTokens
			sum.TotalTokens += d.TotalTokens
			sum.Cost += d.Cost
			sum.SessionCount += d.SessionCount
		})
	out.UsageByModel = fold(out.UsageByModel,
		func(a, b ModelUsage) int {
			return cmp.Or(strings.Compare(a.Model, b.Model), strings.Compare(a.Provider, b.Provider))
		},
		func(sum *ModelUsage, m ModelUsage) { sum.MessageCount += m.MessageCount })
	slices.SortStableFunc(out.UsageByModel, func(a, b ModelUsage) int { return cmp.Compare(b.MessageCount, a.MessageCount) })
	out.UsageByHour = fold(out.UsageByHour,
		func(a, b HourlyUsage) int { return cmp.Compare(a.Hour, b.Hour) },
		func(sum *HourlyUsage, h HourlyUsage) { sum.SessionCount += h.SessionCount })
	out.UsageByDayOfWeek = fold(out.UsageByDayOfWeek,
		func(a, b DayOfWeekUsage) int { return cmp.Compare(a.DayOfWeek, b.DayOfWeek) },
		func(sum *DayOfWeekUsage, d DayOfWeekUsage) {
			sum.SessionCount += d.SessionCount
			sum.PromptTokens += d.PromptTokens
			sum.CompletionTokens += d.CompletionTokens
		})
	out.RecentActivity = fold(out.RecentActivity,
		func(a, b DailyActivity) int { return strings.Compare(a.Day, b.Day) },
		func(sum *DailyActivity, d DailyActivity) {
			sum.SessionCount += d.SessionCount
			sum.TotalTokens += d.TotalTokens
			sum.Cost += d.Cost
		})
	out.ToolUsage = fold(out.ToolUsage,
		func(a, b ToolUsage) int { return strings.Compare(a.ToolName, b.ToolName) },
		func(sum *ToolUsage, t ToolUsage) { sum.CallCount += t.CallCount })
	slices.SortStableFunc(out.ToolUsage, func(a, b ToolUsage) int { return cmp.Compare(b.CallCount, a.CallCount) })
	out.HourDayHeatmap = fold(out.HourDayHeatmap,
		func(a, b HourDayHeatmapPt) int {
			return cmp.Or(cmp.Compare(a.DayOfWeek, b.DayOfWeek), cmp.Compare(a.Hour, b.Hour))
		},
		func(sum *HourDayHeatmapPt, h HourDayHeatmapPt) { sum.SessionCount += h.SessionCount })
	return out
}

// fold sorts rows by order and adds up those it calls equal.
func fold[T any](rows []T, order func(a, b T) int, add func(*T, T)) []T {
	slices.SortStableFunc(rows, order)
	out := rows[:0]
	for _, row := range rows {
		if n := len(out); n > 0 && order(out[n-1], row) == 0 {
			add(&out[n-1], row)
			continue
		}
		out = append(out, row)
	}
	return out
}
