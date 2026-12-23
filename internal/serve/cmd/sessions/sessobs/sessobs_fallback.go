package sessobs

// Cross-store lookup fallback for `sessions status|last|why <id>`: when the
// id is not in the selected store, enumerate the same read-only store
// candidates `sessions list --all-stores` discovers, open each ONLY through
// the strictly read-only observer (mode=ro + PRAGMA query_only, per-store
// bounded open), and return the store holding the session. Nothing is ever
// created, locked, migrated or written: a store that cannot be opened is
// skipped and its reason is reported to the caller.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/PHPCraftdream/rush/internal/config/domains/datadir"
	"github.com/PHPCraftdream/rush/internal/serve/cmd/cli/cmdkit"
	runwtree "github.com/PHPCraftdream/rush/internal/serve/cmd/run/wtree"
	coresession "github.com/PHPCraftdream/rush/internal/session/service"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
	"github.com/spf13/cobra"
)

// fallbackStoreBudget bounds each candidate store's open+resolve so one
// hung store cannot hang the command (mirrors the cross-store listing).
const fallbackStoreBudget = 3 * time.Second

// StoreProbe records one candidate store searched by the fallback: Label
// is the stable relative label (never an absolute machine path when the
// store sits under the main checkout), and Reason is non-empty when the
// store could not be opened and was skipped.
type StoreProbe struct {
	Label  string
	Reason string
}

// FallbackHit is one candidate store that holds the requested session:
// Observer is open and must be closed by the caller, and Session is the
// resolved row (the same cmdkit.ResolveSessionID semantics the selected
// store uses, so hash prefixes resolve identically).
type FallbackHit struct {
	Observer *Observer
	Session  coresession.Session
	Label    string
}

// StoreFlag reads the repeatable --store overrides a fallback caller may
// pass; absent flag yields nil.
func StoreFlag(cmd *cobra.Command) []string {
	stores, _ := cmd.Flags().GetStringSlice("store")
	return stores
}

// FindSessionInStores resolves sessionID across every discovered store
// (plus extraStores, the caller's --store values) and returns the first
// store holding it together with its relative label. When no store holds
// it, the returned hit is nil and probes names every store searched, with
// each skip reason. Candidates are enumerated by datadir discovery
// (selected data directory, <main>/.rush/agent-dbs/*/.rush, per-worktree
// dirs, extras); discovery is read-only stat/ReadDir only.
func FindSessionInStores(ctx context.Context, cwd string, cmd *cobra.Command, extraStores []string, sessionID string) (*FallbackHit, []StoreProbe, error) {
	selected, err := ResolveDataDirFrom(cwd, cmd)
	if err != nil {
		return nil, nil, err
	}
	mainRoot, err := runwtree.MainCheckoutRoot(ctx, cwd)
	if err != nil {
		// Outside a git repository there is no main checkout: discovery
		// degrades to cwd (agent-dbs and --store still work there).
		mainRoot = cwd
	}
	extras := append([]string(nil), extraStores...)
	cands, err := datadir.DiscoverStoreCandidates(mainRoot, selected, WorktreeRefsForDiscovery(ctx, mainRoot), extras)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to discover stores: %w", err)
	}
	probes := make([]StoreProbe, 0, len(cands))
	for _, cand := range cands {
		openCtx, cancel := context.WithTimeout(ctx, fallbackStoreBudget)
		obs, openErr := Open(openCtx, cand.Path)
		if openErr != nil {
			cancel()
			probes = append(probes, StoreProbe{
				Label:  cand.Label,
				Reason: foldStorePath(openErr.Error(), cand.Path, cand.Label),
			})
			continue
		}
		// openCtx stays live through the resolve below: canceling the
		// budget after Open would cancel the read that decides the hit.
		sess, resErr := cmdkit.ResolveSessionID(openCtx, obs.App.Sessions, sessionID)
		cancel()
		if resErr != nil {
			_ = obs.Close()
			// A clean miss (the store simply does not hold the id) is not
			// a skip reason; an I/O or deadline failure is.
			reason := ""
			if treestore.IsUnreadable(resErr) || !strings.Contains(resErr.Error(), "not found") {
				reason = foldStorePath(resErr.Error(), cand.Path, cand.Label)
			}
			probes = append(probes, StoreProbe{Label: cand.Label, Reason: reason})
			continue
		}
		return &FallbackHit{Observer: obs, Session: sess, Label: cand.Label}, probes, nil
	}
	return nil, probes, nil
}

// NotFoundAcrossStores builds the found-nowhere error: the original
// resolve failure plus every store searched, relative labels only, with
// the skip reason of each store that could not be read.
func NotFoundAcrossStores(sessionID string, resolveErr error, probes []StoreProbe) error {
	parts := make([]string, 0, len(probes))
	for _, p := range probes {
		if p.Reason != "" {
			parts = append(parts, p.Label+" ("+p.Reason+")")
			continue
		}
		parts = append(parts, p.Label)
	}
	return fmt.Errorf("session not found: %s (selected store: %v; searched stores: %s)", sessionID, resolveErr, strings.Join(parts, ", "))
}

// foldStorePath hides absolute store paths behind the candidate's relative
// label, mirroring the cross-store listing's unreadable-row rendering.
func foldStorePath(msg, path, label string) string {
	return strings.ReplaceAll(msg, path, label)
}

// WorktreeRefsForDiscovery builds the worktree ref list discovery uses:
// every rush-managed git worktree under mainRoot/worktrees, with Session
// filled from an isolated agent-dbs store whose sessions name the
// worktree as their workspace_root (agent-dbs/<name> is named by the
// session id, not the slug). A git probe failure degrades to no worktree
// candidates; an unreadable isolated store is skipped.
func WorktreeRefsForDiscovery(ctx context.Context, mainRoot string) []datadir.WorktreeRef {
	entries, err := runwtree.ListGitWorktrees(ctx, mainRoot)
	if err != nil {
		return nil
	}
	wtDir := filepath.Join(mainRoot, runwtree.WorktreeDirName)
	refs := make([]datadir.WorktreeRef, 0, len(entries))
	slugs := make(map[string]bool, len(entries))
	for _, e := range entries {
		if filepath.Dir(filepath.Clean(e.Path)) != wtDir {
			continue
		}
		slug := filepath.Base(filepath.Clean(e.Path))
		if runwtree.ValidateWorktreeSlug(slug) != nil {
			continue
		}
		refs = append(refs, datadir.WorktreeRef{Path: e.Path, Slug: slug, Branch: e.Branch})
		slugs[slug] = true
	}
	if len(refs) == 0 {
		return refs
	}
	agentRoot := filepath.Join(mainRoot, ".rush", "agent-dbs")
	isolated, readErr := os.ReadDir(agentRoot)
	if readErr != nil {
		return refs
	}
	for _, e := range isolated {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		if slugs[name] {
			// A slug-named store already matches by WorktreeRef.Slug.
			continue
		}
		openCtx, cancel := context.WithTimeout(ctx, fallbackStoreBudget)
		obs, openErr := Open(openCtx, filepath.Join(agentRoot, name, ".rush"))
		if openErr != nil {
			cancel()
			continue
		}
		sessions, listErr := obs.App.Sessions.List(openCtx)
		cancel()
		_ = obs.Close()
		if listErr != nil && !treestore.IsUnreadable(listErr) {
			continue
		}
		for _, s := range sessions {
			if s.WorkspaceRoot == "" {
				continue
			}
			for i := range refs {
				if refs[i].Session != "" {
					continue
				}
				if datadir.SameDir(refs[i].Path, s.WorkspaceRoot) {
					refs[i].Session = name
				}
			}
		}
	}
	return refs
}
