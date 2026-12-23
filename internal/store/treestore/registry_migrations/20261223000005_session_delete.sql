-- +goose Up
-- A delete decided and maybe unfinished, and a tree folder still to remove.
CREATE TABLE IF NOT EXISTS pending_deletes (
  session_id TEXT PRIMARY KEY,
  tree_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tree_drops (
  tree_id TEXT PRIMARY KEY
);

-- +goose Down
DROP TABLE IF EXISTS tree_drops;
DROP TABLE IF EXISTS pending_deletes;
