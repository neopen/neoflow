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

type nodeExecutionRepository struct {
	query querier
}

func (r *nodeExecutionRepository) CreateMany(ctx context.Context, items []*execution.NodeExecution) error {
	for _, item := range items {
		policy, err := encodeSandboxPolicy(item.SandboxPolicy)
		if err != nil {
			return fmt.Errorf("insert node execution %s/%s: %w", item.RunID, item.NodeID, err)
		}
		_, err = r.query.Exec(ctx,
			`INSERT INTO node_executions
				(id, run_id, node_id, task_type, agent, execution_trust, sandbox_policy,
				 priority, timeout_ms, max_attempts, retry_backoff_ms, available_at,
				 state, attempt, fencing_token, started_at, revision, created_at, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
			         $13, $14, $15, $16, $17, $18, $19)`,
			item.ID, item.RunID, item.NodeID, item.TaskType, item.Agent,
			nullableTrust(item.ExecutionTrust), policy, item.Priority,
			item.Timeout.Milliseconds(), item.MaxAttempts, item.RetryBackoff.Milliseconds(), item.AvailableAt,
			string(item.State), item.Attempt, item.FencingToken, item.StartedAt, item.Revision,
			item.CreatedAt, item.UpdatedAt)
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
		`SELECT id, run_id, node_id, task_type, agent, execution_trust, sandbox_policy,
		        priority, timeout_ms, max_attempts, retry_backoff_ms, available_at,
		        progress_percent, progress_stage, progress_message, progress_updated_at, progress_sequence,
		        state, attempt, fencing_token, started_at, revision, created_at, updated_at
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
		`SELECT id, run_id, node_id, task_type, agent, execution_trust, sandbox_policy,
		        priority, timeout_ms, max_attempts, retry_backoff_ms, available_at,
		        progress_percent, progress_stage, progress_message, progress_updated_at, progress_sequence,
		        state, attempt, fencing_token, started_at, revision, created_at, updated_at
		 FROM node_executions
		 WHERE id = $1`,
		id))
}

func (r *nodeExecutionRepository) ListReady(ctx context.Context, now time.Time, limit int) ([]*execution.NodeExecution, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, run_id, node_id, task_type, agent, execution_trust, sandbox_policy,
		        priority, timeout_ms, max_attempts, retry_backoff_ms, available_at,
		        progress_percent, progress_stage, progress_message, progress_updated_at, progress_sequence,
		        state, attempt, fencing_token, started_at, revision, created_at, updated_at
		 FROM node_executions
		 WHERE state = 'READY' AND available_at <= $1
		 ORDER BY priority, available_at, created_at, id
		 LIMIT $2`,
		now.UTC(), limit)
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

func (r *nodeExecutionRepository) ListTimedOut(ctx context.Context, now time.Time, defaultTimeout time.Duration, limit int) ([]*execution.NodeExecution, error) {
	rows, err := r.query.Query(ctx,
		`SELECT n.id, n.run_id, n.node_id, n.task_type, n.agent, n.execution_trust, n.sandbox_policy,
		        n.priority, n.timeout_ms, n.max_attempts, n.retry_backoff_ms, n.available_at,
		        n.progress_percent, n.progress_stage, n.progress_message, n.progress_updated_at,
		        n.progress_sequence, n.state, n.attempt, n.fencing_token, n.started_at,
		        n.revision, n.created_at, n.updated_at
		 FROM node_executions n
		 JOIN workflow_runs r ON r.id = n.run_id
		 WHERE n.state = 'RUNNING' AND r.status = 'RUNNING' AND n.started_at IS NOT NULL
		   AND n.started_at + (COALESCE(NULLIF(n.timeout_ms, 0), $2) * INTERVAL '1 millisecond') <= $1
		 ORDER BY n.started_at, n.id
		 LIMIT $3`,
		now.UTC(), defaultTimeout.Milliseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("list timed out node executions: %w", err)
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
		return nil, fmt.Errorf("list timed out node executions: %w", err)
	}
	return items, nil
}

func scanNode(row interface{ Scan(dest ...any) error }) (*execution.NodeExecution, error) {
	var (
		item              execution.NodeExecution
		trust             *string
		policy            *[]byte
		timeoutMS         int64
		maxAttempts       int
		retryBackoffMS    int64
		progressUpdatedAt *time.Time
		startedAt         *time.Time
		state             string
		revision          int64
	)
	if err := row.Scan(&item.ID, &item.RunID, &item.NodeID, &item.TaskType, &item.Agent,
		&trust, &policy, &item.Priority, &timeoutMS, &maxAttempts, &retryBackoffMS, &item.AvailableAt,
		&item.ProgressPercent, &item.ProgressStage, &item.ProgressMessage, &progressUpdatedAt,
		&item.ProgressSequence, &state, &item.Attempt, &item.FencingToken, &startedAt, &revision,
		&item.CreatedAt, &item.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: node execution", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan node execution: %w", err)
	}
	if revision <= 0 {
		return nil, fmt.Errorf("node execution %s: invalid persisted revision %d", item.ID, revision)
	}
	item.ExecutionTrust = decodeTrust(trust)
	if policy != nil {
		decoded, err := decodeSandboxPolicy(*policy)
		if err != nil {
			return nil, fmt.Errorf("node execution %s: %w", item.ID, err)
		}
		item.SandboxPolicy = decoded
	}
	item.Timeout = time.Duration(timeoutMS) * time.Millisecond
	item.MaxAttempts = maxAttempts
	item.RetryBackoff = time.Duration(retryBackoffMS) * time.Millisecond
	if progressUpdatedAt != nil {
		item.ProgressUpdatedAt = progressUpdatedAt.UTC()
	}
	if startedAt != nil {
		started := startedAt.UTC()
		item.StartedAt = &started
	}
	item.State = execution.NodeState(state)
	item.Revision = uint64(revision)
	return &item, nil
}

func (r *nodeExecutionRepository) Update(ctx context.Context, item *execution.NodeExecution, expectedRevision uint64) error {
	var progressUpdatedAt *time.Time
	if !item.ProgressUpdatedAt.IsZero() {
		value := item.ProgressUpdatedAt.UTC()
		progressUpdatedAt = &value
	}
	tag, err := r.query.Exec(ctx,
		`UPDATE node_executions
		 SET available_at = $1, progress_percent = $2, progress_stage = $3, progress_message = $4,
		     progress_updated_at = $5, progress_sequence = $6,
		     state = $7, attempt = $8, fencing_token = $9, started_at = $10,
		     revision = $11, updated_at = $12
		 WHERE id = $13 AND revision = $14`,
		item.AvailableAt, item.ProgressPercent, item.ProgressStage, item.ProgressMessage,
		progressUpdatedAt, item.ProgressSequence,
		string(item.State), item.Attempt, item.FencingToken, item.StartedAt, item.Revision, item.UpdatedAt,
		item.ID, expectedRevision)
	if err != nil {
		return fmt.Errorf("update node execution %s: %w", item.ID, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return fmt.Errorf("%w: node execution %s expected revision %d", ports.ErrRevisionConflict, item.ID, expectedRevision)
}
