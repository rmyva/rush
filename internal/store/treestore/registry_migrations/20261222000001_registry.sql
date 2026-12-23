-- +goose Up
-- R2 router catalog only. Existing session data remains in the legacy shared DB.
CREATE TABLE IF NOT EXISTS trees (
  tree_id TEXT PRIMARY KEY,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_index (
  session_id TEXT PRIMARY KEY,
  tree_id TEXT NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS session_index;
DROP TABLE IF EXISTS trees;
