// Copyright (c) 2026 neopen (余一叶知秋尽)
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
	"github.com/neopen/neoflow/internal/domain/registry"
)

type recoveryRepository struct {
	query querier
}

func (r *recoveryRepository) Create(ctx context.Context, item *recovery.Record) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO recovery_records
			(recovery_id, request_id, decision_id, tenant_id, workflow_id, run_id, execution_id,
			 node_execution_id, assignment_id, worker_instance_id, reason, message, checkpoint_id,
			 decision, recovery_status, replay_safety,
			 previous_fencing_token, new_assignment_id, new_fencing_token,
			 created_at, decided_at, completed_at, revision)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
		         $14, $15, $16, $17, NULLIF($18, '')::uuid, NULLIF($19, 0), $20, $21, $22, $23)`,
		item.ID, item.RequestID, item.DecisionID, item.TenantID, item.WorkflowID, item.RunID,
		item.ExecutionID, item.NodeExecutionID, item.AssignmentID, item.WorkerInstanceID,
		item.Reason, item.Message, item.CheckpointID, string(item.Decision), string(item.Status),
		string(item.ReplaySafety), item.PreviousFencingToken, item.NewAssignmentID, item.NewFencingToken,
		item.CreatedAt, item.DecidedAt, item.CompletedAt, item.Revision)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: recovery request %s", ports.ErrAlreadyExists, item.RequestID)
		}
		return fmt.Errorf("insert recovery record %s: %w", item.ID, err)
	}
	return nil
}

const recoveryColumns = `recovery_id::text, request_id, decision_id::text, tenant_id, workflow_id::text,
	run_id::text, execution_id, node_execution_id::text, assignment_id::text,
	worker_instance_id, reason, message, checkpoint_id, decision, recovery_status,
	replay_safety, previous_fencing_token,
	COALESCE(new_assignment_id::text, ''), COALESCE(new_fencing_token, 0),
	created_at, decided_at, completed_at, revision`

func (r *recoveryRepository) Get(ctx context.Context, recoveryID string) (*recovery.Record, error) {
	item, err := scanRecoveryRecord(r.query.QueryRow(ctx,
		`SELECT `+recoveryColumns+` FROM recovery_records WHERE recovery_id = $1`, recoveryID))
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return nil, fmt.Errorf("%w: recovery record %s", ports.ErrNotFound, recoveryID)
		}
		return nil, err
	}
	return item, nil
}

func (r *recoveryRepository) GetByRequestID(ctx context.Context, requestID string) (*recovery.Record, error) {
	return scanRecoveryRecord(r.query.QueryRow(ctx,
		`SELECT `+recoveryColumns+` FROM recovery_records WHERE request_id = $1`, requestID))
}

func (r *recoveryRepository) ListByRun(ctx context.Context, runID string) ([]*recovery.Record, error) {
	rows, err := r.query.Query(ctx,
		`SELECT `+recoveryColumns+`
		 FROM recovery_records
		 WHERE run_id = $1
		 ORDER BY created_at, recovery_id`, runID)
	if err != nil {
		return nil, fmt.Errorf("list recovery records for run %s: %w", runID, err)
	}
	defer rows.Close()

	items := make([]*recovery.Record, 0)
	for rows.Next() {
		item, err := scanRecoveryRecord(rows)
		if err != nil {
			return nil, err
		}
		if item.RunID != runID {
			return nil, fmt.Errorf("recovery record %s run %s does not match %s", item.ID, item.RunID, runID)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list recovery records for run %s: %w", runID, err)
	}
	return items, nil
}

func (r *recoveryRepository) HasOpenManualByNodeExecution(ctx context.Context, nodeExecutionID string) (bool, error) {
	var exists bool
	if err := r.query.QueryRow(ctx,
		`SELECT EXISTS(
			SELECT 1 FROM recovery_records
			WHERE node_execution_id = $1 AND decision = $2 AND recovery_status = $3
		)`,
		nodeExecutionID, string(recovery.DecisionManual), string(recovery.RecordInProgress)).Scan(&exists); err != nil {
		return false, fmt.Errorf("query open manual recovery for node execution %s: %w", nodeExecutionID, err)
	}
	return exists, nil
}

func (r *recoveryRepository) Update(ctx context.Context, item *recovery.Record, expectedRevision uint64) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE recovery_records
		 SET message = $1, recovery_status = $2,
		     new_assignment_id = NULLIF($3, '')::uuid, new_fencing_token = NULLIF($4, 0),
		     completed_at = $5, revision = $6
		 WHERE recovery_id = $7 AND revision = $8`,
		item.Message, string(item.Status), item.NewAssignmentID, item.NewFencingToken,
		item.CompletedAt, item.Revision, item.ID, expectedRevision)
	if err != nil {
		return fmt.Errorf("update recovery record %s: %w", item.ID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: recovery record %s expected revision %d",
			ports.ErrRevisionConflict, item.ID, expectedRevision)
	}
	return nil
}

func scanRecoveryRecord(row interface{ Scan(dest ...any) error }) (*recovery.Record, error) {
	var (
		item         recovery.Record
		decision     string
		status       string
		replaySafety string
		revision     int64
	)
	if err := row.Scan(&item.ID, &item.RequestID, &item.DecisionID, &item.TenantID, &item.WorkflowID,
		&item.RunID, &item.ExecutionID, &item.NodeExecutionID, &item.AssignmentID,
		&item.WorkerInstanceID, &item.Reason, &item.Message, &item.CheckpointID,
		&decision, &status, &replaySafety, &item.PreviousFencingToken, &item.NewAssignmentID,
		&item.NewFencingToken, &item.CreatedAt, &item.DecidedAt, &item.CompletedAt, &revision); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: recovery request", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan recovery record: %w", err)
	}
	if revision <= 0 {
		return nil, fmt.Errorf("recovery record %s: invalid revision %d", item.ID, revision)
	}
	item.Decision = recovery.Decision(decision)
	item.Status = recovery.RecordStatus(status)
	item.ReplaySafety = registry.ReplaySafety(replaySafety)
	if !item.ReplaySafety.Valid() {
		return nil, fmt.Errorf("recovery record %s: invalid replay safety %q", item.ID, replaySafety)
	}
	item.Revision = uint64(revision)
	return &item, nil
}
