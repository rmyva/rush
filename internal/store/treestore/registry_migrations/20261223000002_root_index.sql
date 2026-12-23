-- +goose Up
-- The tree holding a batch root: hooks and wakes know only the root id.
CREATE TABLE IF NOT EXISTS root_index (
  root_id TEXT PRIMARY KEY,
  tree_id TEXT NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS root_index;
