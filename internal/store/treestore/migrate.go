package treestore

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/PHPCraftdream/rush/internal/store/db/migrater"
)

//go:embed registry_migrations/*.sql
var registryMigrations embed.FS

//go:embed tree_migrations/*.sql
var treeMigrations embed.FS

const treeDBName = "tree.db"

func openRegistry(ctx context.Context, dir string) (*sql.DB, error) {
	return openChain(ctx, filepath.Join(dir, "tree_registry.db"), filepath.Join(dir, "registry.migrate.lock"), registryMigrations, "registry_migrations")
}

func openTreeDB(ctx context.Context, dir string) (*sql.DB, error) {
	return openChain(ctx, filepath.Join(dir, treeDBName), filepath.Join(dir, "tree.migrate.lock"), treeMigrations, "tree_migrations")
}

func openChain(ctx context.Context, path, lock string, embedded embed.FS, subdir string) (*sql.DB, error) {
	fsys, err := fs.Sub(embedded, subdir)
	if err != nil {
		return nil, err
	}
	conn, err := migrater.OpenWriter(ctx, path)
	if err != nil {
		return nil, err
	}
	if err := migrater.ApplyLocked(ctx, conn, path, fsys, migrater.MigrateOptions{MayMigrate: true, MigrationLockPath: lock}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("apply isolated store migration: %w", err)
	}
	return conn, nil
}
