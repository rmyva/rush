-- +goose Up
-- R2 metadata-only tree DB; no session/query rows are moved here before R3.
CREATE TABLE IF NOT EXISTS tree_store_marker (
  marker INTEGER PRIMARY KEY CHECK (marker = 1),
  created_at TEXT NOT NULL
);
INSERT OR IGNORE INTO tree_store_marker(marker,created_at) VALUES (1, CURRENT_TIMESTAMP);

-- +goose Down
DROP TABLE IF EXISTS tree_store_marker;
