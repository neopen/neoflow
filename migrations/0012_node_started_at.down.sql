-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

DROP INDEX IF EXISTS node_executions_running_started_idx;
ALTER TABLE node_executions DROP COLUMN IF EXISTS started_at;
