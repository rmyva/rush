package reports

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Fails if mergeStats averages the parts' averages or keeps duplicate keys.
func TestMergeStats(t *testing.T) {
	part := func(sessions, tokens, responses, seconds int64, tool string, calls int64) statsPart {
		return statsPart{
			stats: &Stats{
				Total:     TotalStats{TotalSessions: sessions, TotalTokens: tokens, AvgTokensPerSession: float64(tokens) / float64(sessions)},
				ToolUsage: []ToolUsage{{ToolName: tool, CallCount: calls}},
			},
			responses: responses, respSeconds: seconds,
		}
	}
	got := mergeStats([]statsPart{
		part(1, 100, 1, 10, "ls", 2),
		part(3, 60, 3, 6, "view", 3),
		part(1, 40, 0, 0, "ls", 2),
	})
	require.InDelta(t, 40, got.Total.AvgTokensPerSession, 0.001)
	require.InDelta(t, 4000, got.AvgResponseTimeMs, 0.001)
	require.Equal(t, []ToolUsage{{ToolName: "ls", CallCount: 4}, {ToolName: "view", CallCount: 3}}, got.ToolUsage)
}
