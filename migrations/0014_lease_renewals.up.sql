-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

CREATE TABLE lease_renewals (
    renewal_id TEXT PRIMARY KEY,
    assignment_id UUID NOT NULL REFERENCES assignments (id) ON DELETE CASCADE,
    lease_id TEXT NOT NULL,
    fencing_token BIGINT NOT NULL CHECK (fencing_token > 0),
    worker_instance_id TEXT NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL,
    requested_expires_at TIMESTAMPTZ NOT NULL,
    approved_expires_at TIMESTAMPTZ NOT NULL,
    renew_count INTEGER NOT NULL CHECK (renew_count >= 0),
    response_status TEXT NOT NULL,
    response_payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX lease_renewals_assignment_idx ON lease_renewals (assignment_id);
