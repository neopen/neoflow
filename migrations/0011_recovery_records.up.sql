-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE recovery_records (
    recovery_id UUID PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    decision_id UUID NOT NULL UNIQUE,
    tenant_id TEXT NOT NULL,
    workflow_id UUID NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    execution_id TEXT NOT NULL,
    node_execution_id UUID NOT NULL REFERENCES node_executions (id) ON DELETE CASCADE,
    assignment_id UUID NOT NULL REFERENCES assignments (id) ON DELETE CASCADE,
    worker_instance_id TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL,
    message TEXT NOT NULL DEFAULT '',
    checkpoint_id TEXT NOT NULL DEFAULT '',
    decision TEXT NOT NULL,
    recovery_status TEXT NOT NULL,
    previous_fencing_token BIGINT NOT NULL CHECK (previous_fencing_token > 0),
    new_assignment_id UUID,
    new_fencing_token BIGINT CHECK (new_fencing_token IS NULL OR new_fencing_token > 0),
    created_at TIMESTAMPTZ NOT NULL,
    decided_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    revision BIGINT NOT NULL CHECK (revision > 0)
);

CREATE INDEX recovery_records_run_status_idx ON recovery_records (run_id, recovery_status);
CREATE INDEX recovery_records_node_execution_idx ON recovery_records (node_execution_id);
CREATE INDEX recovery_records_assignment_idx ON recovery_records (assignment_id);
