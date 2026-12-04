-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE workflow_nodes
    ADD COLUMN execution_trust TEXT,
    ADD COLUMN sandbox_policy JSONB;

ALTER TABLE node_executions
    ADD COLUMN execution_trust TEXT,
    ADD COLUMN sandbox_policy JSONB;

ALTER TABLE assignments
    ADD COLUMN execution_trust TEXT,
    ADD COLUMN sandbox_policy JSONB;

ALTER TABLE worker_instances
    ADD COLUMN sandbox_support JSONB;
