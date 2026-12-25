-- Copyright (c) 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

DROP INDEX IF EXISTS execution_checkpoints_active_node_idx;

ALTER TABLE execution_checkpoints
    DROP COLUMN IF EXISTS updated_at,
    DROP COLUMN IF EXISTS superseded_by,
    DROP COLUMN IF EXISTS status;
