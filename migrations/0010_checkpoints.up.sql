-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE execution_checkpoints (
    checkpoint_id TEXT PRIMARY KEY,
    execution_id TEXT NOT NULL,
    assignment_id UUID NOT NULL REFERENCES assignments (id) ON DELETE CASCADE,
    node_execution_id UUID NOT NULL REFERENCES node_executions (id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    tenant_id TEXT NOT NULL,
    workflow_id UUID NOT NULL REFERENCES workflows (id) ON DELETE CASCADE,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    state_version BIGINT NOT NULL CHECK (state_version >= 0),
    resource JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX execution_checkpoints_execution_sequence_idx
    ON execution_checkpoints (execution_id, sequence);
CREATE INDEX execution_checkpoints_node_sequence_idx
    ON execution_checkpoints (node_execution_id, sequence DESC);
CREATE INDEX execution_checkpoints_assignment_idx
    ON execution_checkpoints (assignment_id);
