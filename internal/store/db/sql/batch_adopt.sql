-- ADOPT-A (#293, first increment): dormant adoption metadata queries.
-- Additive only; no legacy writer installs these rows yet (increment B
-- owns the claim competition and the recovery writers).

-- name: CreateBatchAdoptionIfAbsent :execrows
INSERT INTO batch_adoptions
    (root_id, epoch, claim_host_id, state, dispatch_host_id, dispatch_epoch, created_at, updated_at)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
ON CONFLICT (root_id) DO NOTHING;

-- name: GetBatchAdoption :one
SELECT * FROM batch_adoptions WHERE root_id = ?1;

-- name: CreateBatchAdoptParkCursorIfAbsent :execrows
INSERT INTO batch_adopt_park_cursors
    (root_id, node_id, logical_token, dispatch_id, cursor, steps, epoch, created_at, updated_at)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
ON CONFLICT (root_id, node_id, logical_token) DO NOTHING;

-- name: GetBatchAdoptParkCursor :one
SELECT * FROM batch_adopt_park_cursors
WHERE root_id = ?1 AND node_id = ?2 AND logical_token = ?3;

-- name: CountBatchAdoptionRootNodes :one
SELECT count(*) FROM batch_nodes
WHERE node_id = ?1 AND root_id = ?1;

-- name: CountBatchAdoptCursorPairNodes :one
SELECT count(*) FROM batch_nodes
WHERE root_id = ?1 AND node_id = ?2;
