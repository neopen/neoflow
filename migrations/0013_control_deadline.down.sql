-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

DROP INDEX IF EXISTS control_requests_overdue_idx;
ALTER TABLE control_requests DROP COLUMN IF EXISTS apply_deadline_at;
