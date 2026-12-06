-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE control_requests (
    control_id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    workflow_id UUID NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    assignment_id UUID,
    execution_id TEXT NOT NULL DEFAULT '',
    command_type TEXT NOT NULL,
    status TEXT NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    rejection_code TEXT NOT NULL DEFAULT '',
    result_message TEXT NOT NULL DEFAULT '',
    requested_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    revision BIGINT NOT NULL CHECK (revision > 0)
);

CREATE INDEX control_requests_run_status_idx ON control_requests (run_id, status);
CREATE INDEX control_requests_assignment_idx ON control_requests (assignment_id);
