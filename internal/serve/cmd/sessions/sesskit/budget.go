// Run-cost display helpers for the sessions commands (#1130): the row's own
// ledger is OwnCost; "including children" is the subtree budget, computed at
// read time and degraded to the own ledger when the tree read fails.

package sesskit

import (
	"context"
	"fmt"
	"io"
	"sort"

	session "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// SessionBudget returns the session's subtree budget (own + delegation
// children since the last reset); a failed tree read degrades to the own
// ledger rather than showing a wrong-looking zero.
func SessionBudget(ctx context.Context, svc session.Service, s session.Session) float64 {
	budget, err := svc.SubtreeBudget(ctx, s.ID)
	if err != nil {
		return s.OwnCost
	}
	return budget
}

// SessionBudgets maps every listed root to its subtree budget.
func SessionBudgets(ctx context.Context, svc session.Service, sessions []session.Session) map[string]float64 {
	budgets := make(map[string]float64, len(sessions))
	for _, s := range sessions {
		budgets[s.ID] = SessionBudget(ctx, svc, s)
	}
	return budgets
}

// OrderBySubtreeActivity sorts newest-first by max(updated_at) over each
// session's delegation subtree (#1130): a busy child keeps its root at the
// top of `sessions list` without writing the parent's updated_at. A failed
// read falls back to the row's own updated_at.
func OrderBySubtreeActivity(ctx context.Context, svc session.Service, sessions []session.Session) {
	active := make(map[string]int64, len(sessions))
	for _, s := range sessions {
		ts, err := svc.SubtreeUpdatedAt(ctx, s.ID)
		if err != nil {
			ts = s.UpdatedAt
		}
		active[s.ID] = ts
	}
	sort.SliceStable(sessions, func(i, j int) bool {
		return active[sessions[i].ID] > active[sessions[j].ID]
	})
}

// TolerateUnreadable keeps a listing that lacks only unreadable trees, warning
// on w.
func TolerateUnreadable(w io.Writer, err error) error {
	return warnUnreadable(w, err, "the list is incomplete")
}

// WarnIncomplete is TolerateUnreadable for totals.
func WarnIncomplete(w io.Writer, err error) error {
	return warnUnreadable(w, err, "the totals are incomplete")
}

func warnUnreadable(w io.Writer, err error, what string) error {
	if !treestore.IsUnreadable(err) {
		return err
	}
	fmt.Fprintln(w, "warning: "+what+":", err)
	return nil
}
