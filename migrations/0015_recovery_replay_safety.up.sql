-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

ALTER TABLE recovery_records ADD COLUMN replay_safety TEXT NOT NULL DEFAULT 'UNKNOWN';
