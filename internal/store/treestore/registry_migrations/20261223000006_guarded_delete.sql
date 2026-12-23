-- +goose Up
-- A guarded deletion intent is cancelled on replay, not run.
ALTER TABLE pending_deletes ADD COLUMN guarded INTEGER NOT NULL DEFAULT 0;

-- +goose Down
ALTER TABLE pending_deletes DROP COLUMN guarded;
