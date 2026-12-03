-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE outbox_messages ADD COLUMN topic TEXT NOT NULL DEFAULT '';

CREATE TABLE assignments (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    workflow_id UUID NOT NULL REFERENCES workflows (id),
    run_id UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    node_execution_id UUID NOT NULL REFERENCES node_executions (id) ON DELETE CASCADE,
    node_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    agent_version TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    worker_instance_id TEXT NOT NULL,
    neotask_instance_id TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    dispatched_at TIMESTAMPTZ NOT NULL,
    accept_deadline_at TIMESTAMPTZ NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX assignments_one_active_idx
    ON assignments (node_execution_id)
    WHERE status IN ('PENDING', 'ACCEPTED');

CREATE INDEX assignments_worker_active_idx
    ON assignments (worker_instance_id)
    WHERE status IN ('PENDING', 'ACCEPTED');

CREATE TABLE leases (
    id UUID PRIMARY KEY,
    assignment_id UUID NOT NULL UNIQUE REFERENCES assignments (id) ON DELETE CASCADE,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    status TEXT NOT NULL,
    owner_worker_id TEXT NOT NULL,
    owner_worker_instance_id TEXT NOT NULL,
    issued_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    renew_count INTEGER NOT NULL DEFAULT 0 CHECK (renew_count >= 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX leases_status_expires_idx ON leases (status, expires_at);

CREATE TABLE fencing_counters (
    scope_id TEXT PRIMARY KEY,
    value BIGINT NOT NULL CHECK (value > 0)
);
