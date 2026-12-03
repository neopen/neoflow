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
	"github.com/neopen/neoflow/internal/domain/workflow"
)

type workflowRepository struct {
	query querier
}

func (r *workflowRepository) Create(ctx context.Context, item *workflow.Workflow) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO workflows (id, tenant_id, name, definition_version, status, revision, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		item.ID, item.TenantID, item.Name, item.DefinitionVersion, string(item.Status), item.Revision, item.CreatedAt, item.UpdatedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: %s", ports.ErrAlreadyExists, item.ID)
		}
		return fmt.Errorf("insert workflow %s: %w", item.ID, err)
	}
	return nil
}

func (r *workflowRepository) Get(ctx context.Context, tenantID, workflowID string) (*workflow.Workflow, error) {
	var (
		item     workflow.Workflow
		status   string
		revision int64
	)
	err := r.query.QueryRow(ctx,
		`SELECT id, tenant_id, name, definition_version, status, revision, created_at, updated_at
		 FROM workflows WHERE id = $1 AND tenant_id = $2`, workflowID, tenantID).
		Scan(&item.ID, &item.TenantID, &item.Name, &item.DefinitionVersion, &status, &revision, &item.CreatedAt, &item.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: %s", ports.ErrNotFound, workflowID)
		}
		return nil, fmt.Errorf("query workflow %s: %w", workflowID, err)
	}
	if revision <= 0 {
		return nil, fmt.Errorf("workflow %s: invalid persisted revision %d", workflowID, revision)
	}
	item.Status = workflow.Status(status)
	item.Revision = uint64(revision)
	return &item, nil
}

func (r *workflowRepository) Update(ctx context.Context, item *workflow.Workflow, expectedRevision uint64) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE workflows SET name = $3, definition_version = $4, status = $5, revision = $6, updated_at = $7
		 WHERE id = $1 AND tenant_id = $2 AND revision = $8`,
		item.ID, item.TenantID, item.Name, item.DefinitionVersion, string(item.Status),
		item.Revision, item.UpdatedAt, expectedRevision)
	if err != nil {
		return fmt.Errorf("update workflow %s: %w", item.ID, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}

	var exists bool
	if err := r.query.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM workflows WHERE id = $1 AND tenant_id = $2)`,
		item.ID, item.TenantID).Scan(&exists); err != nil {
		return fmt.Errorf("check workflow %s: %w", item.ID, err)
	}
	if !exists {
		return fmt.Errorf("%w: %s", ports.ErrNotFound, item.ID)
	}
	return fmt.Errorf("%w: expected revision %d", ports.ErrRevisionConflict, expectedRevision)
}
