// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/recovery"
)

const checkpointColumns = `checkpoint_id, execution_id, assignment_id::text,
	node_execution_id::text, run_id::text, tenant_id, workflow_id::text, fencing_token,
	sequence, state_version, resource, created_at, received_at, status, superseded_by, updated_at`

type checkpointRepository struct {
	query querier
}

func (r *checkpointRepository) Create(ctx context.Context, item *recovery.Checkpoint) error {
	status := item.Status
	if status == "" {
		status = recovery.CheckpointActive
	}
	updatedAt := item.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = item.ReceivedAt
	}
	_, err := r.query.Exec(ctx,
		`INSERT INTO execution_checkpoints
			(checkpoint_id, execution_id, assignment_id, node_execution_id, run_id, tenant_id,
			 workflow_id, fencing_token, sequence, state_version, resource, created_at,
			 received_at, status, superseded_by, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		item.ID, item.ExecutionID, item.AssignmentID, item.NodeExecutionID, item.RunID, item.TenantID,
		item.WorkflowID, item.FencingToken, item.Sequence, item.StateVersion, item.Resource,
		item.CreatedAt, item.ReceivedAt, string(status), item.SupersededBy, updatedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: checkpoint %s", ports.ErrAlreadyExists, item.ID)
		}
		return fmt.Errorf("insert checkpoint %s: %w", item.ID, err)
	}
	return nil
}

func (r *checkpointRepository) Get(ctx context.Context, checkpointID string) (*recovery.Checkpoint, error) {
	return scanCheckpoint(r.query.QueryRow(ctx,
		`SELECT `+checkpointColumns+` FROM execution_checkpoints WHERE checkpoint_id = $1`,
		checkpointID))
}

func (r *checkpointRepository) LatestByExecution(ctx context.Context, executionID string) (*recovery.Checkpoint, error) {
	return scanCheckpoint(r.query.QueryRow(ctx,
		`SELECT `+checkpointColumns+`
		 FROM execution_checkpoints
		 WHERE execution_id = $1 AND status = 'ACTIVE'
		 ORDER BY sequence DESC
		 LIMIT 1`, executionID))
}

func (r *checkpointRepository) LatestByNodeExecution(ctx context.Context, nodeExecutionID string) (*recovery.Checkpoint, error) {
	return scanCheckpoint(r.query.QueryRow(ctx,
		`SELECT `+checkpointColumns+`
		 FROM execution_checkpoints
		 WHERE node_execution_id = $1 AND status = 'ACTIVE'
		 ORDER BY received_at DESC, sequence DESC
		 LIMIT 1`, nodeExecutionID))
}

func (r *checkpointRepository) ListActive(ctx context.Context, limit int) ([]*recovery.Checkpoint, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := r.query.Query(ctx,
		`SELECT `+checkpointColumns+`
		 FROM execution_checkpoints
		 WHERE status = 'ACTIVE'
		 ORDER BY received_at, sequence
		 LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list active checkpoints: %w", err)
	}
	defer rows.Close()

	var items []*recovery.Checkpoint
	for rows.Next() {
		item, err := scanCheckpoint(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list active checkpoints: %w", err)
	}
	return items, nil
}

func (r *checkpointRepository) SupersedeActiveByNodeExecution(
	ctx context.Context,
	nodeExecutionID, supersededBy string,
	now time.Time,
) error {
	_, err := r.query.Exec(ctx,
		`UPDATE execution_checkpoints
		 SET status = 'SUPERSEDED', superseded_by = $2, updated_at = $3
		 WHERE node_execution_id = $1 AND status = 'ACTIVE'`,
		nodeExecutionID, supersededBy, now.UTC())
	if err != nil {
		return fmt.Errorf("supersede active checkpoints for node execution %s: %w", nodeExecutionID, err)
	}
	return nil
}

func (r *checkpointRepository) Expire(ctx context.Context, checkpointID string, now time.Time) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE execution_checkpoints
		 SET status = 'EXPIRED', updated_at = $2
		 WHERE checkpoint_id = $1 AND status = 'ACTIVE'`,
		checkpointID, now.UTC())
	if err != nil {
		return fmt.Errorf("expire checkpoint %s: %w", checkpointID, err)
	}
	if tag.RowsAffected() == 0 {
		if _, err := r.Get(ctx, checkpointID); err != nil {
			return err
		}
	}
	return nil
}

func scanCheckpoint(row interface{ Scan(dest ...any) error }) (*recovery.Checkpoint, error) {
	var (
		item         recovery.Checkpoint
		resource     []byte
		status       string
		supersededBy string
	)
	if err := row.Scan(&item.ID, &item.ExecutionID, &item.AssignmentID, &item.NodeExecutionID,
		&item.RunID, &item.TenantID, &item.WorkflowID, &item.FencingToken, &item.Sequence,
		&item.StateVersion, &resource, &item.CreatedAt, &item.ReceivedAt,
		&status, &supersededBy, &item.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: checkpoint", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan checkpoint: %w", err)
	}
	item.Resource = resource
	item.Status = recovery.CheckpointStatus(status)
	item.SupersededBy = supersededBy
	return &item, nil
}
