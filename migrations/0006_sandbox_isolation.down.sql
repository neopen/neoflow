-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE worker_instances DROP COLUMN IF EXISTS sandbox_support;

ALTER TABLE assignments
    DROP COLUMN IF EXISTS sandbox_policy,
    DROP COLUMN IF EXISTS execution_trust;

ALTER TABLE node_executions
    DROP COLUMN IF EXISTS sandbox_policy,
    DROP COLUMN IF EXISTS execution_trust;

ALTER TABLE workflow_nodes
    DROP COLUMN IF EXISTS sandbox_policy,
    DROP COLUMN IF EXISTS execution_trust;
