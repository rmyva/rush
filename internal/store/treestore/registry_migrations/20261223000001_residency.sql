-- +goose Up
-- Where a tree's session data lives; rows written by R2 are 'shared'.
ALTER TABLE trees ADD COLUMN residency TEXT NOT NULL DEFAULT 'shared' CHECK (residency IN ('shared', 'tree'));

-- +goose Down
ALTER TABLE trees DROP COLUMN residency;
