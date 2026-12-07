// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/registry"
)

type workerRepository struct {
	query querier
}

func (r *workerRepository) Create(ctx context.Context, item *registry.WorkerInstance) error {
	sequence, err := persistedInt64(item.Sequence, "sequence")
	if err != nil {
		return err
	}
	revision, err := persistedInt64(item.Revision, "revision")
	if err != nil {
		return err
	}
	_, err = r.query.Exec(ctx,
		`INSERT INTO worker_instances (
			worker_instance_id, neotask_instance_id, worker_id, runtime_version,
			registration_id, registration_hash, status, sequence,
			active_execution_count, queued_execution_count,
			advertisements, sandbox_support,
			registered_at, last_heartbeat_at, expires_at, revision, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`,
		item.WorkerInstanceID, item.NeoTaskInstanceID, item.WorkerID, item.RuntimeVersion,
		item.RegistrationID, item.RegistrationHash, string(item.Status), sequence,
		item.ActiveExecutionCount, item.QueuedExecutionCount, item.Advertisements,
		encodeSandboxSupport(item.SandboxSupport),
		item.RegisteredAt, nullableTime(item.LastHeartbeatAt), nullableTime(item.ExpiresAt),
		revision, item.CreatedAt, item.UpdatedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: worker %s", ports.ErrAlreadyExists, item.WorkerInstanceID)
		}
		return fmt.Errorf("insert worker instance %s: %w", item.WorkerInstanceID, err)
	}
	return nil
}

func (r *workerRepository) Get(ctx context.Context, workerInstanceID string) (*registry.WorkerInstance, error) {
	row := r.query.QueryRow(ctx,
		`SELECT worker_instance_id, neotask_instance_id, worker_id, runtime_version,
			registration_id, registration_hash, status, sequence,
			active_execution_count, queued_execution_count, advertisements, sandbox_support,
			registered_at, last_heartbeat_at, expires_at, revision, created_at, updated_at
		 FROM worker_instances WHERE worker_instance_id = $1`, workerInstanceID)
	return scanWorker(row, workerInstanceID)
}

func (r *workerRepository) GetByRegistration(ctx context.Context, registrationID string) (*registry.WorkerInstance, error) {
	row := r.query.QueryRow(ctx,
		`SELECT worker_instance_id, neotask_instance_id, worker_id, runtime_version,
			registration_id, registration_hash, status, sequence,
			active_execution_count, queued_execution_count, advertisements, sandbox_support,
			registered_at, last_heartbeat_at, expires_at, revision, created_at, updated_at
		 FROM worker_instances WHERE registration_id = $1`, registrationID)
	return scanWorker(row, registrationID)
}

func (r *workerRepository) ListActive(ctx context.Context, now time.Time, limit int) ([]*registry.WorkerInstance, error) {
	rows, err := r.query.Query(ctx,
		`SELECT worker_instance_id, neotask_instance_id, worker_id, runtime_version,
			registration_id, registration_hash, status, sequence,
			active_execution_count, queued_execution_count, advertisements, sandbox_support,
			registered_at, last_heartbeat_at, expires_at, revision, created_at, updated_at
		 FROM worker_instances
		 WHERE status IN ('READY', 'BUSY')
		   AND last_heartbeat_at IS NOT NULL
		   AND expires_at IS NOT NULL
		   AND expires_at > $1
		 ORDER BY last_heartbeat_at DESC
		 LIMIT $2`,
		now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list active workers: %w", err)
	}
	defer rows.Close()

	var items []*registry.WorkerInstance
	for rows.Next() {
		item, err := scanWorker(rows, "active worker")
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list active workers: %w", err)
	}
	return items, nil
}

func (r *workerRepository) ListExpiredActive(ctx context.Context, now time.Time, limit int) ([]*registry.WorkerInstance, error) {
	rows, err := r.query.Query(ctx,
		`SELECT worker_instance_id, neotask_instance_id, worker_id, runtime_version,
			registration_id, registration_hash, status, sequence,
			active_execution_count, queued_execution_count, advertisements, sandbox_support,
			registered_at, last_heartbeat_at, expires_at, revision, created_at, updated_at
		 FROM worker_instances
		 WHERE status IN ('STARTING', 'READY', 'BUSY', 'DRAINING')
		   AND expires_at IS NOT NULL
		   AND expires_at <= $1
		 ORDER BY expires_at, worker_instance_id
		 LIMIT $2`,
		now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list expired active workers: %w", err)
	}
	defer rows.Close()

	var items []*registry.WorkerInstance
	for rows.Next() {
		item, err := scanWorker(rows, "expired worker")
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list expired active workers: %w", err)
	}
	return items, nil
}

func (r *workerRepository) Update(ctx context.Context, item *registry.WorkerInstance, expectedRevision uint64) error {
	sequence, err := persistedInt64(item.Sequence, "sequence")
	if err != nil {
		return err
	}
	revision, err := persistedInt64(item.Revision, "revision")
	if err != nil {
		return err
	}
	expected, err := persistedInt64(expectedRevision, "expected revision")
	if err != nil {
		return err
	}
	tag, err := r.query.Exec(ctx,
		`UPDATE worker_instances SET
			neotask_instance_id = $2, worker_id = $3, runtime_version = $4,
			registration_id = $5, registration_hash = $6, status = $7, sequence = $8,
			active_execution_count = $9, queued_execution_count = $10,
			advertisements = $11, sandbox_support = $12, registered_at = $13, last_heartbeat_at = $14,
			expires_at = $15, revision = $16, updated_at = $17
		 WHERE worker_instance_id = $1 AND revision = $18`,
		item.WorkerInstanceID, item.NeoTaskInstanceID, item.WorkerID, item.RuntimeVersion,
		item.RegistrationID, item.RegistrationHash, string(item.Status), sequence,
		item.ActiveExecutionCount, item.QueuedExecutionCount, item.Advertisements,
		encodeSandboxSupport(item.SandboxSupport), item.RegisteredAt,
		nullableTime(item.LastHeartbeatAt), nullableTime(item.ExpiresAt), revision, item.UpdatedAt, expected)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: registration %s", ports.ErrAlreadyExists, item.RegistrationID)
		}
		return fmt.Errorf("update worker instance %s: %w", item.WorkerInstanceID, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}

	var exists bool
	if err := r.query.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM worker_instances WHERE worker_instance_id = $1)`,
		item.WorkerInstanceID).Scan(&exists); err != nil {
		return fmt.Errorf("check worker instance %s: %w", item.WorkerInstanceID, err)
	}
	if !exists {
		return fmt.Errorf("%w: %s", ports.ErrNotFound, item.WorkerInstanceID)
	}
	return fmt.Errorf("%w: expected revision %d", ports.ErrRevisionConflict, expectedRevision)
}

type workerScanner interface {
	Scan(dest ...any) error
}

func scanWorker(row workerScanner, lookup string) (*registry.WorkerInstance, error) {
	var (
		item            registry.WorkerInstance
		status          string
		sequence        int64
		revision        int64
		lastHeartbeatAt *time.Time
		expiresAt       *time.Time
	)
	if err := row.Scan(
		&item.WorkerInstanceID, &item.NeoTaskInstanceID, &item.WorkerID, &item.RuntimeVersion,
		&item.RegistrationID, &item.RegistrationHash, &status, &sequence,
		&item.ActiveExecutionCount, &item.QueuedExecutionCount, &item.Advertisements,
		&item.SandboxSupport, &item.RegisteredAt, &lastHeartbeatAt, &expiresAt, &revision,
		&item.CreatedAt, &item.UpdatedAt,
	); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", ports.ErrNotFound, lookup)
		}
		return nil, fmt.Errorf("query worker instance %s: %w", lookup, err)
	}
	if sequence < 0 || revision <= 0 {
		return nil, fmt.Errorf("worker instance %s: invalid persisted sequence/revision", lookup)
	}
	item.Status = registry.Status(status)
	item.Sequence = uint64(sequence)
	item.Revision = uint64(revision)
	if lastHeartbeatAt != nil {
		item.LastHeartbeatAt = lastHeartbeatAt.UTC()
	}
	if expiresAt != nil {
		item.ExpiresAt = expiresAt.UTC()
	}
	item.Advertisements = json.RawMessage(append([]byte(nil), item.Advertisements...))
	item.SandboxSupport = json.RawMessage(append([]byte(nil), item.SandboxSupport...))
	return &item, nil
}

const maxInt64 = uint64(1<<63 - 1)

func persistedInt64(value uint64, field string) (int64, error) {
	if value > maxInt64 {
		return 0, fmt.Errorf("persisted %s %d exceeds int64 range", field, value)
	}
	return int64(value), nil
}

func nullableTime(value time.Time) any {
	if value.IsZero() {
		return nil
	}
	return value.UTC()
}
