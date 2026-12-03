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
	"github.com/neopen/neoflow/internal/domain/execution"
)

type nodeExecutionRepository struct {
	query querier
}

func (r *nodeExecutionRepository) CreateMany(ctx context.Context, items []*execution.NodeExecution) error {
	for _, item := range items {
		_, err := r.query.Exec(ctx,
			`INSERT INTO node_executions
				(id, run_id, node_id, task_type, agent, state, attempt, fencing_token, revision, created_at, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
			item.ID, item.RunID, item.NodeID, item.TaskType, item.Agent, string(item.State),
			item.Attempt, item.FencingToken, item.Revision, item.CreatedAt, item.UpdatedAt)
		if err != nil {
			if isUniqueViolation(err) {
				return fmt.Errorf("%w: node execution %s/%s", ports.ErrAlreadyExists, item.RunID, item.NodeID)
			}
			return fmt.Errorf("insert node execution %s/%s: %w", item.RunID, item.NodeID, err)
		}
	}
	return nil
}

func (r *nodeExecutionRepository) ListByRun(ctx context.Context, runID string) ([]*execution.NodeExecution, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, run_id, node_id, task_type, agent, state, attempt, fencing_token,
		        revision, created_at, updated_at
		 FROM node_executions
		 WHERE run_id = $1
		 ORDER BY created_at, node_id`,
		runID)
	if err != nil {
		return nil, fmt.Errorf("list node executions for run %s: %w", runID, err)
	}
	defer rows.Close()

	var items []*execution.NodeExecution
	for rows.Next() {
		item, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list node executions for run %s: %w", runID, err)
	}
	return items, nil
}

func (r *nodeExecutionRepository) Get(ctx context.Context, id string) (*execution.NodeExecution, error) {
	return scanNode(r.query.QueryRow(ctx,
		`SELECT id, run_id, node_id, task_type, agent, state, attempt, fencing_token,
		        revision, created_at, updated_at
		 FROM node_executions
		 WHERE id = $1`,
		id))
}

func (r *nodeExecutionRepository) ListReady(ctx context.Context, limit int) ([]*execution.NodeExecution, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, run_id, node_id, task_type, agent, state, attempt, fencing_token,
		        revision, created_at, updated_at
		 FROM node_executions
		 WHERE state = 'READY'
		 ORDER BY created_at, id
		 LIMIT $1`,
		limit)
	if err != nil {
		return nil, fmt.Errorf("list ready node executions: %w", err)
	}
	defer rows.Close()

	var items []*execution.NodeExecution
	for rows.Next() {
		item, err := scanNode(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list ready node executions: %w", err)
	}
	return items, nil
}

func scanNode(row interface{ Scan(dest ...any) error }) (*execution.NodeExecution, error) {
	var (
		item     execution.NodeExecution
		state    string
		revision int64
	)
	if err := row.Scan(&item.ID, &item.RunID, &item.NodeID, &item.TaskType, &item.Agent,
		&state, &item.Attempt, &item.FencingToken, &revision, &item.CreatedAt, &item.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: node execution", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan node execution: %w", err)
	}
	if revision <= 0 {
		return nil, fmt.Errorf("node execution %s: invalid persisted revision %d", item.ID, revision)
	}
	item.State = execution.NodeState(state)
	item.Revision = uint64(revision)
	return &item, nil
}

func (r *nodeExecutionRepository) Update(ctx context.Context, item *execution.NodeExecution, expectedRevision uint64) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE node_executions
		 SET state = $1, attempt = $2, fencing_token = $3, revision = $4, updated_at = $5
		 WHERE id = $6 AND revision = $7`,
		string(item.State), item.Attempt, item.FencingToken, item.Revision, item.UpdatedAt,
		item.ID, expectedRevision)
	if err != nil {
		return fmt.Errorf("update node execution %s: %w", item.ID, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return fmt.Errorf("%w: node execution %s expected revision %d", ports.ErrRevisionConflict, item.ID, expectedRevision)
}
