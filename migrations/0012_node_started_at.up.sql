-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE node_executions ADD COLUMN started_at TIMESTAMPTZ;

UPDATE node_executions SET started_at = updated_at WHERE state = 'RUNNING';

CREATE INDEX node_executions_running_started_idx
    ON node_executions (started_at)
    WHERE state = 'RUNNING';
