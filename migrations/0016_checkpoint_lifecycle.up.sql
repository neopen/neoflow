-- Copyright (c) 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE execution_checkpoints
    ADD COLUMN status TEXT NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'SUPERSEDED', 'EXPIRED')),
    ADD COLUMN superseded_by TEXT NOT NULL DEFAULT '',
    ADD COLUMN updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

UPDATE execution_checkpoints SET updated_at = received_at;

CREATE INDEX execution_checkpoints_active_node_idx
    ON execution_checkpoints (node_execution_id, received_at DESC)
    WHERE status = 'ACTIVE';
