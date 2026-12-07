// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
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
	"github.com/neopen/neoflow/internal/domain/control"
)

type controlRepository struct {
	query querier
}

func (r *controlRepository) Create(ctx context.Context, item *control.Request) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO control_requests
			(control_id, tenant_id, workflow_id, run_id, assignment_id, execution_id, command_type,
			 status, fencing_token, rejection_code, result_message, requested_at, apply_deadline_at,
			 updated_at, completed_at, revision)
		 VALUES ($1, $2, $3, $4, NULLIF($5, '')::uuid, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)`,
		item.ID, item.TenantID, item.WorkflowID, item.RunID, item.AssignmentID, item.ExecutionID,
		item.CommandType, string(item.Status), item.FencingToken, item.RejectionCode, item.ResultMessage,
		item.RequestedAt, item.ApplyDeadlineAt, item.UpdatedAt, item.CompletedAt, item.Revision)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: control %s", ports.ErrAlreadyExists, item.ID)
		}
		return fmt.Errorf("insert control %s: %w", item.ID, err)
	}
	return nil
}

func (r *controlRepository) Get(ctx context.Context, controlID string) (*control.Request, error) {
	row := r.query.QueryRow(ctx,
		`SELECT control_id::text, tenant_id, workflow_id::text, run_id::text, COALESCE(assignment_id::text, ''),
		        execution_id, command_type, status, fencing_token, rejection_code, result_message,
		        requested_at, apply_deadline_at, updated_at, completed_at, revision
		 FROM control_requests WHERE control_id = $1`, controlID)
	item, err := scanControl(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: control %s", ports.ErrNotFound, controlID)
		}
		return nil, fmt.Errorf("query control %s: %w", controlID, err)
	}
	return item, nil
}

func (r *controlRepository) ListByRun(ctx context.Context, runID string) ([]*control.Request, error) {
	rows, err := r.query.Query(ctx,
		`SELECT control_id::text, tenant_id, workflow_id::text, run_id::text, COALESCE(assignment_id::text, ''),
		        execution_id, command_type, status, fencing_token, rejection_code, result_message,
		        requested_at, apply_deadline_at, updated_at, completed_at, revision
		 FROM control_requests WHERE run_id = $1 ORDER BY requested_at, control_id`, runID)
	if err != nil {
		return nil, fmt.Errorf("list controls for run %s: %w", runID, err)
	}
	defer rows.Close()

	items := make([]*control.Request, 0, 8)
	for rows.Next() {
		item, err := scanControl(rows)
		if err != nil {
			return nil, fmt.Errorf("scan control of run %s: %w", runID, err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate controls of run %s: %w", runID, err)
	}
	return items, nil
}

func (r *controlRepository) ListOverdue(ctx context.Context, now time.Time, limit int) ([]*control.Request, error) {
	rows, err := r.query.Query(ctx,
		`SELECT control_id::text, tenant_id, workflow_id::text, run_id::text, COALESCE(assignment_id::text, ''),
		        execution_id, command_type, status, fencing_token, rejection_code, result_message,
		        requested_at, apply_deadline_at, updated_at, completed_at, revision
		 FROM control_requests
		 WHERE status IN ('PENDING', 'ACCEPTED') AND apply_deadline_at IS NOT NULL AND apply_deadline_at <= $1
		 ORDER BY apply_deadline_at, control_id
		 LIMIT $2`,
		now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list overdue controls: %w", err)
	}
	defer rows.Close()

	items := make([]*control.Request, 0, 8)
	for rows.Next() {
		item, err := scanControl(rows)
		if err != nil {
			return nil, fmt.Errorf("scan overdue control: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate overdue controls: %w", err)
	}
	return items, nil
}

func (r *controlRepository) Update(ctx context.Context, item *control.Request, expectedRevision uint64) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE control_requests
		 SET status = $1, rejection_code = $2, result_message = $3, updated_at = $4,
		     completed_at = $5, revision = $6
		 WHERE control_id = $7 AND revision = $8`,
		string(item.Status), item.RejectionCode, item.ResultMessage, item.UpdatedAt,
		item.CompletedAt, item.Revision, item.ID, expectedRevision)
	if err != nil {
		return fmt.Errorf("update control %s: %w", item.ID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: control %s expected revision %d", ports.ErrRevisionConflict, item.ID, expectedRevision)
	}
	return nil
}

func scanControl(row interface{ Scan(dest ...any) error }) (*control.Request, error) {
	var (
		item     control.Request
		status   string
		revision int64
	)
	if err := row.Scan(&item.ID, &item.TenantID, &item.WorkflowID, &item.RunID, &item.AssignmentID,
		&item.ExecutionID, &item.CommandType, &status, &item.FencingToken, &item.RejectionCode,
		&item.ResultMessage, &item.RequestedAt, &item.ApplyDeadlineAt, &item.UpdatedAt, &item.CompletedAt, &revision); err != nil {
		return nil, err
	}
	if revision <= 0 {
		return nil, fmt.Errorf("control %s: invalid revision %d", item.ID, revision)
	}
	item.Status = control.Status(status)
	item.Revision = uint64(revision)
	return &item, nil
}
