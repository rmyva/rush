package treestore

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func newStore(t *testing.T, dataDir string, maxOpen int) *Store {
	t.Helper()
	s, err := New(context.Background(), dataDir, maxOpen)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func requireTree(t *testing.T, s *Store, sessionID, treeID string) {
	t.Helper()
	got, err := s.Resolve(context.Background(), sessionID)
	require.NoError(t, err)
	require.Equal(t, treeID, got, "tree of %s", sessionID)
}

func requireUnindexed(t *testing.T, s *Store, sessionID string) {
	t.Helper()
	_, err := s.Resolve(context.Background(), sessionID)
	require.ErrorIs(t, err, ErrUnknownSession)
}

// Fails if AddChild records the parent id as the tree instead of the parent's tree.
func TestDescendantsResolveToTheRoot(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, t.TempDir(), 1)
	require.NoError(t, s.Create(ctx, "root"))
	require.NoError(t, s.AddChild(ctx, "child", "root"))
	require.NoError(t, s.AddChild(ctx, "grandchild", "child"))
	requireTree(t, s, "root", "root")
	requireTree(t, s, "grandchild", "root")
	requireUnindexed(t, s, "unknown")
}

// Fails if AddChild stops deleting the entry an earlier session of the id left.
func TestChildOfUnindexedParentStaysUnindexed(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, t.TempDir(), 1)
	require.NoError(t, s.AddChild(ctx, "child", "old"))
	requireUnindexed(t, s, "child")
	require.NoError(t, s.Create(ctx, "reused"))
	require.NoError(t, s.AddChild(ctx, "reused", "old"))
	requireUnindexed(t, s, "reused")
}

// Fails if Create keeps a stale index entry (ON CONFLICT DO NOTHING).
func TestCreateReplacesStaleIndexEntry(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, t.TempDir(), 1)
	require.NoError(t, s.Create(ctx, "other"))
	require.NoError(t, s.AddChild(ctx, "reused", "other"))
	require.NoError(t, s.Create(ctx, "reused"))
	requireTree(t, s, "reused", "reused")
}

// Fails if treeDir uses the session id as the directory name.
func TestTreeDirectoryNamesAreSafeAndDistinct(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	s := newStore(t, dataDir, 1)
	ids := []string{"Abc", "abc", "CON", "nul.txt", `a:b*?"<>|`, "..", `..\..\x`, "a/b", "trail. ", strings.Repeat("x", 300)}
	for _, id := range ids {
		require.NoError(t, s.Create(ctx, id), id)
		requireTree(t, s, id, id)
	}
	entries, err := os.ReadDir(filepath.Join(dataDir, "trees"))
	require.NoError(t, err)
	name := regexp.MustCompile(`^[0-9a-f]{32}$`)
	dirs := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dirs++
		require.Regexp(t, name, e.Name())
		require.FileExists(t, filepath.Join(dataDir, "trees", e.Name(), "tree.db"))
	}
	require.Equal(t, len(ids), dirs)
}

// Fails if Create stops being idempotent across independent stores.
func TestConcurrentCreateFromTwoStores(t *testing.T) {
	dataDir := t.TempDir()
	stores := []*Store{newStore(t, dataDir, 1), newStore(t, dataDir, 1)}
	errs := make([]error, len(stores))
	var wg sync.WaitGroup
	for i, s := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = s.Create(context.Background(), "root")
		}()
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	requireTree(t, stores[0], "root", "root")
}

// Fails if evictLocked stops skipping leased handles (the e.refs == 0 check).
func TestPoolKeepsLeasedHandles(t *testing.T) {
	ctx := context.Background()
	s := newStore(t, t.TempDir(), 1)
	require.NoError(t, s.Create(ctx, "a"))
	require.NoError(t, s.Create(ctx, "b"))
	first, err := s.Open(ctx, "a")
	require.NoError(t, err)
	_, err = s.Open(ctx, "missing")
	require.Error(t, err)
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.onWait = cancel
	_, err = s.Open(waitCtx, "b")
	require.ErrorIs(t, err, context.Canceled, "a leased handle was evicted")
	s.onWait = nil
	require.ErrorIs(t, s.Close(), ErrInUse)
	require.NoError(t, first.Write.PingContext(ctx))
	require.NoError(t, s.Release("a"))
	require.Error(t, s.Release("a"))
	_, err = s.Open(ctx, "b")
	require.NoError(t, err)
	require.Error(t, first.Write.PingContext(ctx), "the evicted writer stayed open")
	require.Error(t, first.Read.PingContext(ctx), "the evicted reader stayed open")
	require.NoError(t, s.Release("b"))
	require.NoError(t, s.Close())
}

// Fails if OpenForLayout ignores the layout and opens a registry for single.
func TestOpenForLayout(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	require.Nil(t, OpenForLayout(ctx, dataDir, ""))
	require.Nil(t, OpenForLayout(ctx, dataDir, "single"))
	require.NoDirExists(t, filepath.Join(dataDir, "trees"))

	s := OpenForLayout(ctx, dataDir, "per_tree")
	require.NotNil(t, s)
	require.NoError(t, s.Close())

	blocked := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(blocked, "trees"), nil, 0o600))
	broken := OpenForLayout(ctx, blocked, "per_tree")
	require.Nil(t, broken)
	require.NoError(t, broken.Close())
}
