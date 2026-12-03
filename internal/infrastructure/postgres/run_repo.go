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
	"github.com/neopen/neoflow/internal/domain/execution"
)

type runRepository struct {
	query querier
}

func (r *runRepository) Create(ctx context.Context, item *execution.Run) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO workflow_runs
			(id, tenant_id, workflow_id, definition_version, status, revision, created_at, started_at, updated_at, finished_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		item.ID, item.TenantID, item.WorkflowID, item.DefinitionVersion, string(item.State),
		item.Revision, item.CreatedAt, item.StartedAt, item.UpdatedAt, item.FinishedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: run %s", ports.ErrAlreadyExists, item.ID)
		}
		return fmt.Errorf("insert workflow run %s: %w", item.ID, err)
	}
	return nil
}

func (r *runRepository) Get(ctx context.Context, tenantID, workflowID, runID string) (*execution.Run, error) {
	return scanRun(r.query.QueryRow(ctx,
		`SELECT id, tenant_id, workflow_id, definition_version, status, revision,
		        created_at, started_at, updated_at, finished_at
		 FROM workflow_runs
		 WHERE id = $1 AND tenant_id = $2 AND workflow_id = $3`,
		runID, tenantID, workflowID))
}

func (r *runRepository) GetByID(ctx context.Context, runID string) (*execution.Run, error) {
	return scanRun(r.query.QueryRow(ctx,
		`SELECT id, tenant_id, workflow_id, definition_version, status, revision,
		        created_at, started_at, updated_at, finished_at
		 FROM workflow_runs
		 WHERE id = $1`,
		runID))
}

func (r *runRepository) GetActive(ctx context.Context, tenantID, workflowID string) (*execution.Run, error) {
	return scanRun(r.query.QueryRow(ctx,
		`SELECT id, tenant_id, workflow_id, definition_version, status, revision,
		        created_at, started_at, updated_at, finished_at
		 FROM workflow_runs
		 WHERE tenant_id = $1 AND workflow_id = $2
		   AND status IN ('RUNNING', 'PAUSING', 'PAUSED', 'CANCELLING')
		 ORDER BY created_at DESC
		 LIMIT 1`,
		tenantID, workflowID))
}

func (r *runRepository) Update(ctx context.Context, item *execution.Run, expectedRevision uint64) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE workflow_runs
		 SET status = $1, revision = $2, updated_at = $3, finished_at = $4
		 WHERE id = $5 AND tenant_id = $6 AND workflow_id = $7 AND revision = $8`,
		string(item.State), item.Revision, item.UpdatedAt, item.FinishedAt,
		item.ID, item.TenantID, item.WorkflowID, expectedRevision)
	if err != nil {
		return fmt.Errorf("update workflow run %s: %w", item.ID, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return fmt.Errorf("%w: run %s expected revision %d", ports.ErrRevisionConflict, item.ID, expectedRevision)
}

func (r *runRepository) List(ctx context.Context, tenantID, workflowID string, limit int) ([]*execution.Run, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, tenant_id, workflow_id, definition_version, status, revision,
		        created_at, started_at, updated_at, finished_at
		 FROM workflow_runs
		 WHERE tenant_id = $1 AND workflow_id = $2
		 ORDER BY created_at DESC
		 LIMIT $3`,
		tenantID, workflowID, limit)
	if err != nil {
		return nil, fmt.Errorf("list workflow runs for %s: %w", workflowID, err)
	}
	defer rows.Close()

	items := make([]*execution.Run, 0, limit)
	for rows.Next() {
		item, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list workflow runs for %s: %w", workflowID, err)
	}
	return items, nil
}

type runScanner interface {
	Scan(dest ...any) error
}

func scanRun(row runScanner) (*execution.Run, error) {
	var (
		item     execution.Run
		status   string
		revision int64
		finished *time.Time
	)
	if err := row.Scan(&item.ID, &item.TenantID, &item.WorkflowID, &item.DefinitionVersion,
		&status, &revision, &item.CreatedAt, &item.StartedAt, &item.UpdatedAt, &finished); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: workflow run", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan workflow run: %w", err)
	}
	if revision <= 0 {
		return nil, fmt.Errorf("workflow run %s: invalid persisted revision %d", item.ID, revision)
	}
	item.State = execution.RunState(status)
	item.Revision = uint64(revision)
	if finished != nil {
		utc := finished.UTC()
		item.FinishedAt = &utc
	}
	return &item, nil
}
