-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE workflow_nodes
    ADD COLUMN priority INTEGER NOT NULL DEFAULT 50 CHECK (priority >= 0 AND priority <= 100),
    ADD COLUMN timeout_ms BIGINT NOT NULL DEFAULT 0 CHECK (timeout_ms >= 0),
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts BETWEEN 1 AND 10),
    ADD COLUMN retry_backoff_ms BIGINT NOT NULL DEFAULT 0 CHECK (retry_backoff_ms >= 0);

ALTER TABLE node_executions
    ADD COLUMN priority INTEGER NOT NULL DEFAULT 50 CHECK (priority >= 0 AND priority <= 100),
    ADD COLUMN timeout_ms BIGINT NOT NULL DEFAULT 0 CHECK (timeout_ms >= 0),
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts BETWEEN 1 AND 10),
    ADD COLUMN retry_backoff_ms BIGINT NOT NULL DEFAULT 0 CHECK (retry_backoff_ms >= 0),
    ADD COLUMN available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN progress_percent DOUBLE PRECISION NOT NULL DEFAULT 0 CHECK (progress_percent >= 0 AND progress_percent <= 100),
    ADD COLUMN progress_stage TEXT NOT NULL DEFAULT '',
    ADD COLUMN progress_message TEXT NOT NULL DEFAULT '',
    ADD COLUMN progress_updated_at TIMESTAMPTZ,
    ADD COLUMN progress_sequence BIGINT NOT NULL DEFAULT 0 CHECK (progress_sequence >= 0);

ALTER TABLE worker_instances
    ADD COLUMN active_execution_count INTEGER NOT NULL DEFAULT 0 CHECK (active_execution_count >= 0),
    ADD COLUMN queued_execution_count INTEGER NOT NULL DEFAULT 0 CHECK (queued_execution_count >= 0);
