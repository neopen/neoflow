-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE worker_instances
    DROP COLUMN IF EXISTS queued_execution_count,
    DROP COLUMN IF EXISTS active_execution_count;

ALTER TABLE node_executions
    DROP COLUMN IF EXISTS progress_sequence,
    DROP COLUMN IF EXISTS progress_updated_at,
    DROP COLUMN IF EXISTS progress_message,
    DROP COLUMN IF EXISTS progress_stage,
    DROP COLUMN IF EXISTS progress_percent,
    DROP COLUMN IF EXISTS available_at,
    DROP COLUMN IF EXISTS retry_backoff_ms,
    DROP COLUMN IF EXISTS max_attempts,
    DROP COLUMN IF EXISTS timeout_ms,
    DROP COLUMN IF EXISTS priority;

ALTER TABLE workflow_nodes
    DROP COLUMN IF EXISTS retry_backoff_ms,
    DROP COLUMN IF EXISTS max_attempts,
    DROP COLUMN IF EXISTS timeout_ms,
    DROP COLUMN IF EXISTS priority;
