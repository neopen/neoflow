-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE outbox_messages
    ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN next_attempt_at TIMESTAMPTZ,
    ADD COLUMN last_error TEXT NOT NULL DEFAULT '',
    ADD COLUMN dead_lettered_at TIMESTAMPTZ;

CREATE INDEX outbox_messages_due_idx
    ON outbox_messages ((COALESCE(next_attempt_at, occurred_at)))
    WHERE published_at IS NULL AND dead_lettered_at IS NULL;
