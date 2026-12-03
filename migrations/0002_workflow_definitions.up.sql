-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE workflow_versions (
    id UUID PRIMARY KEY,
    workflow_id UUID NOT NULL REFERENCES workflows (id),
    version BIGINT NOT NULL CHECK (version > 0),
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE (workflow_id, version)
);

CREATE TABLE workflow_nodes (
    workflow_version_id UUID NOT NULL REFERENCES workflow_versions (id),
    node_id TEXT NOT NULL,
    task_type TEXT NOT NULL,
    agent TEXT,
    join_policy TEXT NOT NULL,
    PRIMARY KEY (workflow_version_id, node_id)
);

CREATE TABLE node_dependencies (
    workflow_version_id UUID NOT NULL REFERENCES workflow_versions (id),
    from_node_id TEXT NOT NULL,
    to_node_id TEXT NOT NULL,
    PRIMARY KEY (workflow_version_id, from_node_id, to_node_id),
    CHECK (from_node_id <> to_node_id)
);
