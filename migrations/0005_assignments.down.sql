-- Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
-- Licensed under the Apache License, Version 2.0.
-- See LICENSE File For Details.

DROP TABLE IF EXISTS fencing_counters;
DROP TABLE IF EXISTS leases;
DROP TABLE IF EXISTS assignments;
ALTER TABLE outbox_messages DROP COLUMN IF EXISTS topic;
