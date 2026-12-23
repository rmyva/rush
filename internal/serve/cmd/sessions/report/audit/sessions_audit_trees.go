package sessaudit

// Sessions whose data is in a tree database are audited by the same queries,
// one database at a time, and merged with the shared store's.

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/serve/cmd/sessions/sesskit"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// auditPart is what one database contributed.
type auditPart struct {
	rows     []auditSessionRow
	findings []auditFinding
	batch    *auditBatchScan
}

// auditScanDB audits the sessions of one database matching the selection.
func auditScanDB(ctx context.Context, db *sql.DB, schema auditSchema, dataDir string, args []string, all bool, since time.Duration) (auditPart, error) {
	var part auditPart
	rows, err := auditMatchSessions(ctx, db, args, all, since)
	if err != nil || len(rows) == 0 {
		return part, err
	}
	part.rows = rows
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
	}
	// The batch facts come from batch_nodes over the same
	// read-only handle, and the unfinished_jobs rule counts held roots; a
	// leftover legacy async_jobs table is reported, not read.
	part.batch, err = auditScanBatchFacts(ctx, db, dataDir, ids)
	if err != nil {
		return part, fmt.Errorf("read batch facts of %s: %w", dataDir, err)
	}
	part.findings, err = auditFindings(ctx, db, schema, ids, since, part.batch)
	return part, err
}

// auditScanTrees appends the parts of every tree database. unread names the
// trees that could not be audited.
func auditScanTrees(ctx context.Context, parts []auditPart, dataDir string, args []string, all bool, since time.Duration) ([]auditPart, string, error) {
	tree := treestore.OpenReadOnly(ctx, dataDir)
	defer func() { _ = tree.Close() }()
	err := tree.ReadTrees(ctx, func(conns treestore.Conns) error {
		schema, issues := auditInspectSchema(ctx, conns.Read)
		if len(issues) > 0 {
			return errors.New(strings.Join(issues, "; "))
		}
		part, err := auditScanDB(ctx, conns.Read, schema, dataDir, args, all, since)
		if err == nil {
			parts = append(parts, part)
		}
		return err
	})
	if treestore.IsUnreadable(err) {
		return parts, err.Error(), nil
	}
	return parts, "", err
}

// auditMergeParts joins the parts, sessions newest first and findings in the
// order of their sessions.
func auditMergeParts(parts []auditPart) ([]auditSessionRow, []auditFinding, *auditBatchScan) {
	var rows []auditSessionRow
	var findings []auditFinding
	batch := &auditBatchScan{
		Facts:       map[string]sesskit.BatchSessionFacts{},
		StateCounts: map[string]map[string]int64{},
	}
	for _, part := range parts {
		rows = append(rows, part.rows...)
		findings = append(findings, part.findings...)
		if part.batch == nil {
			continue
		}
		for id, f := range part.batch.Facts {
			batch.Facts[id] = f
			batch.StateCounts[id] = part.batch.StateCounts[id]
		}
	}
	slices.SortStableFunc(rows, func(a, b auditSessionRow) int { return cmp.Compare(b.UpdatedAt, a.UpdatedAt) })
	at := make(map[string]int, len(rows))
	for i, row := range rows {
		at[row.ID] = i
	}
	slices.SortStableFunc(findings, func(a, b auditFinding) int { return cmp.Compare(at[a.SessionID], at[b.SessionID]) })
	return rows, findings, batch
}

// auditKeepSelected drops what belongs to a match the selection rejected.
func auditKeepSelected(rows []auditSessionRow, findings []auditFinding, batch *auditBatchScan) ([]auditFinding, *auditBatchScan) {
	selected := make(map[string]bool, len(rows))
	for _, row := range rows {
		selected[row.ID] = true
	}
	for id := range batch.Facts {
		if !selected[id] {
			delete(batch.Facts, id)
			delete(batch.StateCounts, id)
		}
	}
	return slices.DeleteFunc(findings, func(f auditFinding) bool { return !selected[f.SessionID] }), batch
}
