-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE workflow_runs (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    workflow_id UUID NOT NULL REFERENCES workflows (id),
    definition_version TEXT NOT NULL,
    status TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ
);

CREATE INDEX workflow_runs_tenant_created_idx
    ON workflow_runs (tenant_id, created_at DESC);

CREATE UNIQUE INDEX workflow_runs_one_active_idx
    ON workflow_runs (workflow_id)
    WHERE status IN ('RUNNING', 'PAUSING', 'PAUSED', 'CANCELLING');

CREATE TABLE node_executions (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    node_id TEXT NOT NULL,
    task_type TEXT NOT NULL,
    agent TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    fencing_token BIGINT NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE (run_id, node_id)
);

CREATE INDEX node_executions_state_idx ON node_executions (state, run_id);
