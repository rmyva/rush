-- +goose Up
-- A tree may hold work of a kind: scans open only the trees named here.
CREATE TABLE IF NOT EXISTS tree_work (
  tree_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  PRIMARY KEY (tree_id, kind)
);

-- +goose Down
DROP TABLE IF EXISTS tree_work;
