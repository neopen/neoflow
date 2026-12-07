-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE control_requests ADD COLUMN apply_deadline_at TIMESTAMPTZ;

CREATE INDEX control_requests_overdue_idx
    ON control_requests (apply_deadline_at)
    WHERE status IN ('PENDING', 'ACCEPTED');
