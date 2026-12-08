// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/recovery"
)

type checkpointRepository struct {
	query querier
}

func (r *checkpointRepository) Create(ctx context.Context, item *recovery.Checkpoint) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO execution_checkpoints
			(checkpoint_id, execution_id, assignment_id, node_execution_id, run_id, tenant_id,
			 workflow_id, fencing_token, sequence, state_version, resource, created_at, received_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		item.ID, item.ExecutionID, item.AssignmentID, item.NodeExecutionID, item.RunID, item.TenantID,
		item.WorkflowID, item.FencingToken, item.Sequence, item.StateVersion, item.Resource,
		item.CreatedAt, item.ReceivedAt)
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
		`SELECT checkpoint_id, execution_id, assignment_id::text, node_execution_id::text,
		        run_id::text, tenant_id, workflow_id::text, fencing_token, sequence,
		        state_version, resource, created_at, received_at
		 FROM execution_checkpoints WHERE checkpoint_id = $1`, checkpointID))
}

func (r *checkpointRepository) LatestByExecution(ctx context.Context, executionID string) (*recovery.Checkpoint, error) {
	return scanCheckpoint(r.query.QueryRow(ctx,
		`SELECT checkpoint_id, execution_id, assignment_id::text, node_execution_id::text,
		        run_id::text, tenant_id, workflow_id::text, fencing_token, sequence,
		        state_version, resource, created_at, received_at
		 FROM execution_checkpoints
		 WHERE execution_id = $1
		 ORDER BY sequence DESC
		 LIMIT 1`, executionID))
}

func (r *checkpointRepository) LatestByNodeExecution(ctx context.Context, nodeExecutionID string) (*recovery.Checkpoint, error) {
	return scanCheckpoint(r.query.QueryRow(ctx,
		`SELECT checkpoint_id, execution_id, assignment_id::text, node_execution_id::text,
		        run_id::text, tenant_id, workflow_id::text, fencing_token, sequence,
		        state_version, resource, created_at, received_at
		 FROM execution_checkpoints
		 WHERE node_execution_id = $1
		 ORDER BY sequence DESC
		 LIMIT 1`, nodeExecutionID))
}

func scanCheckpoint(row interface{ Scan(dest ...any) error }) (*recovery.Checkpoint, error) {
	var (
		item     recovery.Checkpoint
		resource []byte
	)
	if err := row.Scan(&item.ID, &item.ExecutionID, &item.AssignmentID, &item.NodeExecutionID,
		&item.RunID, &item.TenantID, &item.WorkflowID, &item.FencingToken, &item.Sequence,
		&item.StateVersion, &resource, &item.CreatedAt, &item.ReceivedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: checkpoint", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan checkpoint: %w", err)
	}
	item.Resource = resource
	return &item, nil
}
