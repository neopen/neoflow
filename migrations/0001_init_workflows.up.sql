-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE workflows (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    name TEXT NOT NULL,
    definition_version TEXT NOT NULL,
    status TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX workflows_tenant_id_created_at_idx ON workflows (tenant_id, created_at DESC);

CREATE TABLE outbox_messages (
    id UUID PRIMARY KEY,
    type TEXT NOT NULL,
    subject_type TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_messages_unpublished_idx
    ON outbox_messages (occurred_at)
    WHERE published_at IS NULL;

CREATE TABLE inbox_messages (
    message_id TEXT PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
