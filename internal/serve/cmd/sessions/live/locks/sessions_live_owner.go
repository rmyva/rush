package sesslocks

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/PHPCraftdream/rush/internal/app"
	sessionlock "github.com/PHPCraftdream/rush/internal/session/proc/sessionlock"
	"github.com/PHPCraftdream/rush/internal/session/service/routed"
	"github.com/PHPCraftdream/rush/internal/store/treestore"
)

// LiveOwnerProtection briefly probes the exclusive session lock, then checks
// the run-driver marker. Either check fails closed so maintenance cannot
// remove history underneath a live owner. Exported: the root gc and reset
// --force paths (root sessions_gc.go / sessions_reset.go) call it until their
// wiring batch.
func LiveOwnerProtection(ctx context.Context, a *app.App, id string) string {
	lock, err := sessionlock.TryAcquireSessionLock(a.Config().Options.DataDirectory, id)
	if err != nil {
		var busy *sessionlock.SessionLockBusyError
		if errors.As(err, &busy) {
			return "a turn holds the session lock"
		}
		return fmt.Sprintf("session lock state could not be read (fail closed): %v", err)
	}
	_ = lock.Release()

	activity, err := a.SessionActivity(ctx, id)
	if err != nil {
		return "live-owner state could not be read (fail closed)"
	}
	if activity.Facts.Driver != nil {
		return "a live `rush run` loop still drives it"
	}
	if containsUnreadableFact(activity.Facts.Unreadable, "the session's driver markers") {
		return "live-owner state could not be read (fail closed)"
	}
	return ""
}

func containsUnreadableFact(facts []string, want string) bool {
	for _, fact := range facts {
		if fact == want {
			return true
		}
	}
	return false
}

// Maintenance of sessions whose rows are in a tree database: their unfinished
// work is read from the tree and from shared (queued tasks live there).

// sessionTrees is nil when no session can be in a tree database.
func sessionTrees(a *app.App) *treestore.Store {
	if t, ok := a.Sessions.(interface{ Trees() *treestore.Store }); ok {
		return t.Trees()
	}
	return nil
}

// HasTreeSessions is true also when tree data cannot be read.
func HasTreeSessions(ctx context.Context, a *app.App) bool {
	found := false
	err := sessionTrees(a).ReadTrees(ctx, func(treestore.Conns) error {
		found = true
		return nil
	})
	return found || err != nil
}

// TreeSessionProtection reports whether id is a tree session and, for one, why
// it must be kept. What cannot be read keeps the session.
func TreeSessionProtection(ctx context.Context, a *app.App, id string) (resident bool, reason string) {
	trees := sessionTrees(a)
	if trees == nil {
		return false, ""
	}
	resident, err := trees.TreeResident(ctx, id)
	if err != nil {
		return false, fmt.Sprintf("its location could not be read (fail closed): %v", err)
	}
	if !resident {
		return false, ""
	}
	_, read, release, err := routed.SessionHandles(ctx, a.Sessions, id, a.DB(), a.DB())
	if err != nil {
		return true, fmt.Sprintf("its tree database cannot be read (fail closed): %v", err)
	}
	defer release()
	for _, q := range []expireQuerier{read, a.DB()} {
		work, err := countSessionWorkReferences(ctx, q, id)
		if err != nil {
			return true, fmt.Sprintf("its unfinished work could not be read (fail closed): %v", err)
		}
		if work > 0 {
			return true, "it has unfinished work"
		}
	}
	return true, ""
}

// DeleteTreeSession deletes one tree session, holding its lock, and only while
// it has no unfinished work.
func DeleteTreeSession(ctx context.Context, a *app.App, id string) error {
	return withExpireCandidateProbes(a.Config().Options.DataDirectory, id, []string{id}, func() error {
		return deleteResidentSessions(ctx, a, []string{id}, func(txCtx context.Context, tx *sql.Tx) error {
			work, err := countSessionWorkReferences(txCtx, tx, id)
			if err != nil {
				return err
			}
			if work > 0 {
				return fmt.Errorf("session has unfinished work: %q", id)
			}
			return nil
		})
	})
}

// deleteResidentSessions adds the shared store's work rows to guard.
func deleteResidentSessions(ctx context.Context, a *app.App, ids []string, guard func(context.Context, *sql.Tx) error) error {
	deleter, ok := a.Sessions.(interface {
		DeleteResidentGuarded(context.Context, []string, func(context.Context, *sql.Tx) error) error
	})
	if !ok {
		return fmt.Errorf("session store cannot delete tree sessions under a guard")
	}
	return deleter.DeleteResidentGuarded(ctx, ids, func(txCtx context.Context, tx *sql.Tx) error {
		if err := guard(txCtx, tx); err != nil {
			return err
		}
		for _, id := range ids {
			work, err := countSessionWorkReferences(txCtx, a.DB(), id)
			if err != nil {
				return err
			}
			if work > 0 {
				return fmt.Errorf("session tree has pending work: %q", id)
			}
		}
		return nil
	})
}

// discoverTreeExpireCandidates is discoverExpireCandidates over every tree, one
// at a time. An unreadable tree is reported and kept.
func discoverTreeExpireCandidates(ctx context.Context, shared *sql.DB, trees *treestore.Store, dataDir string, age time.Duration, now time.Time) ([]expireCandidate, error) {
	var found []expireCandidate
	err := trees.ReadTrees(ctx, func(conns treestore.Conns) error {
		part, err := discoverExpireCandidates(ctx, conns.Read, dataDir, age, now)
		found = append(found, part...)
		return err
	})
	if treestore.IsUnreadable(err) {
		fmt.Fprintf(os.Stderr, "keep: %v\n", err)
	} else if err != nil {
		return nil, err
	}
	eligible := found[:0]
next:
	for _, c := range found {
		c.Tree = true
		for _, id := range c.Members {
			work, err := countSessionWorkReferences(ctx, shared, id)
			if err != nil {
				return nil, err
			}
			if work > 0 {
				continue next
			}
		}
		eligible = append(eligible, c)
	}
	return eligible, nil
}
