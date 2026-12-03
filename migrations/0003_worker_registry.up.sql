-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE worker_instances (
    worker_instance_id TEXT PRIMARY KEY,
    neotask_instance_id TEXT NOT NULL,
    worker_id TEXT NOT NULL,
    runtime_version TEXT NOT NULL,
    registration_id TEXT NOT NULL UNIQUE,
    registration_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    sequence BIGINT NOT NULL DEFAULT 0 CHECK (sequence >= 0),
    advertisements JSONB NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL,
    last_heartbeat_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    revision BIGINT NOT NULL CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX worker_instances_status_heartbeat_idx
    ON worker_instances (status, last_heartbeat_at DESC);
