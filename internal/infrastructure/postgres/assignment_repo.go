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
	"github.com/neopen/neoflow/internal/domain/assignment"
)

type assignmentRepository struct {
	query querier
}

func (r *assignmentRepository) Create(ctx context.Context, item *assignment.Assignment) error {
	policy, err := encodeSandboxPolicy(item.SandboxPolicy)
	if err != nil {
		return fmt.Errorf("insert assignment %s: %w", item.ID, err)
	}
	_, err = r.query.Exec(ctx,
		`INSERT INTO assignments (
			id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
			agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
			execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
			accept_deadline_at, revision, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13,
		         $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)`,
		item.ID, item.TenantID, item.WorkflowID, item.RunID, item.NodeExecutionID, item.NodeID,
		item.TaskID, item.ExecutionID, item.AgentID, item.AgentVersion, item.WorkerID,
		item.WorkerInstanceID, item.NeoTaskInstanceID, nullableTrust(item.ExecutionTrust), policy,
		string(item.Status), item.Attempt, item.FencingToken, item.DispatchedAt,
		item.AcceptDeadlineAt, item.Revision, item.CreatedAt, item.UpdatedAt)
	if err != nil {
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: assignment %s", ports.ErrAlreadyExists, item.ID)
		}
		return fmt.Errorf("insert assignment %s: %w", item.ID, err)
	}

	_, err = r.query.Exec(ctx,
		`INSERT INTO leases (
			id, assignment_id, fencing_token, status, owner_worker_id, owner_worker_instance_id,
			issued_at, expires_at, renew_count, revision, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1, $10, $11)`,
		item.Lease.ID, item.ID, item.Lease.FencingToken, string(item.Lease.Status),
		item.WorkerID, item.WorkerInstanceID, item.Lease.IssuedAt, item.Lease.ExpiresAt,
		item.Lease.RenewCount, item.CreatedAt, item.UpdatedAt)
	if err != nil {
		return fmt.Errorf("insert lease %s: %w", item.Lease.ID, err)
	}
	return nil
}

func (r *assignmentRepository) Get(ctx context.Context, assignmentID string) (*assignment.Assignment, error) {
	row := r.query.QueryRow(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments WHERE id = $1`, assignmentID)
	item, err := scanAssignment(row)
	if err != nil {
		return nil, err
	}
	lease, err := r.getLease(ctx, item.ID)
	if err != nil {
		return nil, err
	}
	item.Lease = lease
	return item, nil
}

func (r *assignmentRepository) GetByExecutionID(ctx context.Context, executionID string) (*assignment.Assignment, error) {
	row := r.query.QueryRow(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments WHERE execution_id = $1`, executionID)
	item, err := scanAssignment(row)
	if err != nil {
		return nil, err
	}
	lease, err := r.getLease(ctx, item.ID)
	if err != nil {
		return nil, err
	}
	item.Lease = lease
	return item, nil
}

func (r *assignmentRepository) GetActiveByNodeExecution(ctx context.Context, nodeExecutionID string) (*assignment.Assignment, error) {
	row := r.query.QueryRow(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments
		 WHERE node_execution_id = $1 AND status IN ('PENDING', 'ACCEPTED')`,
		nodeExecutionID)
	item, err := scanAssignment(row)
	if err != nil {
		return nil, err
	}
	lease, err := r.getLease(ctx, item.ID)
	if err != nil {
		return nil, err
	}
	item.Lease = lease
	return item, nil
}

func (r *assignmentRepository) ListActiveByRun(ctx context.Context, runID string) ([]*assignment.Assignment, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments
		 WHERE run_id = $1 AND status IN ('PENDING', 'ACCEPTED')
		 ORDER BY created_at`,
		runID)
	if err != nil {
		return nil, fmt.Errorf("list active assignments for run %s: %w", runID, err)
	}

	var items []*assignment.Assignment
	for rows.Next() {
		item, err := scanAssignment(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("list active assignments for run %s: %w", runID, err)
	}
	rows.Close()

	for _, item := range items {
		lease, err := r.getLease(ctx, item.ID)
		if err != nil {
			return nil, err
		}
		item.Lease = lease
	}
	return items, nil
}

func (r *assignmentRepository) ListPendingExpired(ctx context.Context, now time.Time, limit int) ([]*assignment.Assignment, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments
		 WHERE status = 'PENDING' AND accept_deadline_at <= $1
		 ORDER BY accept_deadline_at, id
		 LIMIT $2`,
		now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list expired pending assignments: %w", err)
	}

	var items []*assignment.Assignment
	for rows.Next() {
		item, err := scanAssignment(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("list expired pending assignments: %w", err)
	}
	rows.Close()

	for _, item := range items {
		lease, err := r.getLease(ctx, item.ID)
		if err != nil {
			return nil, err
		}
		item.Lease = lease
	}
	return items, nil
}

func (r *assignmentRepository) ListAcceptedLeaseExpired(ctx context.Context, now time.Time, limit int) ([]*assignment.Assignment, error) {
	rows, err := r.query.Query(ctx,
		`SELECT a.id, a.tenant_id, a.workflow_id, a.run_id, a.node_execution_id, a.node_id, a.task_id, a.execution_id,
		        a.agent_id, a.agent_version, a.worker_id, a.worker_instance_id, a.neotask_instance_id,
		        a.execution_trust, a.sandbox_policy, a.status, a.attempt, a.fencing_token, a.dispatched_at,
		        a.accept_deadline_at, a.revision, a.created_at, a.updated_at
		 FROM assignments a
		 JOIN leases l ON l.assignment_id = a.id
		 WHERE a.status = 'ACCEPTED' AND l.status = 'ACTIVE' AND l.expires_at <= $1
		 ORDER BY l.expires_at, a.id
		 LIMIT $2`,
		now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list expired accepted leases: %w", err)
	}

	var items []*assignment.Assignment
	for rows.Next() {
		item, err := scanAssignment(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("list expired accepted leases: %w", err)
	}
	rows.Close()

	for _, item := range items {
		lease, err := r.getLease(ctx, item.ID)
		if err != nil {
			return nil, err
		}
		item.Lease = lease
	}
	return items, nil
}

func (r *assignmentRepository) ListAcceptedByWorkerInstance(ctx context.Context, workerInstanceID string) ([]*assignment.Assignment, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments
		 WHERE worker_instance_id = $1 AND status = 'ACCEPTED'
		 ORDER BY created_at, id`,
		workerInstanceID)
	if err != nil {
		return nil, fmt.Errorf("list accepted assignments for worker %s: %w", workerInstanceID, err)
	}

	var items []*assignment.Assignment
	for rows.Next() {
		item, err := scanAssignment(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("list accepted assignments for worker %s: %w", workerInstanceID, err)
	}
	rows.Close()

	for _, item := range items {
		lease, err := r.getLease(ctx, item.ID)
		if err != nil {
			return nil, err
		}
		item.Lease = lease
	}
	return items, nil
}

func (r *assignmentRepository) ListPendingByWorkerInstance(ctx context.Context, workerInstanceID string) ([]*assignment.Assignment, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, tenant_id, workflow_id, run_id, node_execution_id, node_id, task_id, execution_id,
		        agent_id, agent_version, worker_id, worker_instance_id, neotask_instance_id,
		        execution_trust, sandbox_policy, status, attempt, fencing_token, dispatched_at,
		        accept_deadline_at, revision, created_at, updated_at
		 FROM assignments
		 WHERE worker_instance_id = $1 AND status = 'PENDING'
		 ORDER BY created_at, id`,
		workerInstanceID)
	if err != nil {
		return nil, fmt.Errorf("list pending assignments for worker %s: %w", workerInstanceID, err)
	}

	var items []*assignment.Assignment
	for rows.Next() {
		item, err := scanAssignment(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("list pending assignments for worker %s: %w", workerInstanceID, err)
	}
	rows.Close()

	for _, item := range items {
		lease, err := r.getLease(ctx, item.ID)
		if err != nil {
			return nil, err
		}
		item.Lease = lease
	}
	return items, nil
}

func (r *assignmentRepository) CountActiveByWorker(ctx context.Context, workerInstanceID string) (int, error) {
	var count int
	if err := r.query.QueryRow(ctx,
		`SELECT COUNT(*) FROM assignments
		 WHERE worker_instance_id = $1 AND status IN ('PENDING', 'ACCEPTED')`,
		workerInstanceID).Scan(&count); err != nil {
		return 0, fmt.Errorf("count active assignments for worker %s: %w", workerInstanceID, err)
	}
	return count, nil
}

func (r *assignmentRepository) Update(ctx context.Context, item *assignment.Assignment, expectedRevision uint64) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE assignments
		 SET status = $1, revision = $2, updated_at = $3
		 WHERE id = $4 AND revision = $5`,
		string(item.Status), item.Revision, item.UpdatedAt, item.ID, expectedRevision)
	if err != nil {
		return fmt.Errorf("update assignment %s: %w", item.ID, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("%w: assignment %s expected revision %d", ports.ErrRevisionConflict, item.ID, expectedRevision)
	}
	if _, err := r.query.Exec(ctx,
		`UPDATE leases SET status = $1, renew_count = $2, expires_at = $3, updated_at = $4
		 WHERE assignment_id = $5`,
		string(item.Lease.Status), item.Lease.RenewCount, item.Lease.ExpiresAt, item.UpdatedAt, item.ID); err != nil {
		return fmt.Errorf("update lease for assignment %s: %w", item.ID, err)
	}
	return nil
}

func (r *assignmentRepository) getLease(ctx context.Context, assignmentID string) (assignment.Lease, error) {
	var (
		lease  assignment.Lease
		status string
	)
	if err := r.query.QueryRow(ctx,
		`SELECT id, fencing_token, status, issued_at, expires_at, renew_count
		 FROM leases WHERE assignment_id = $1`, assignmentID).
		Scan(&lease.ID, &lease.FencingToken, &status, &lease.IssuedAt, &lease.ExpiresAt, &lease.RenewCount); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return assignment.Lease{}, fmt.Errorf("%w: lease for assignment %s", ports.ErrNotFound, assignmentID)
		}
		return assignment.Lease{}, fmt.Errorf("query lease for assignment %s: %w", assignmentID, err)
	}
	lease.Status = assignment.LeaseStatus(status)
	return lease, nil
}

func scanAssignment(row interface{ Scan(dest ...any) error }) (*assignment.Assignment, error) {
	var (
		item     assignment.Assignment
		trust    *string
		policy   *[]byte
		status   string
		revision int64
	)
	if err := row.Scan(&item.ID, &item.TenantID, &item.WorkflowID, &item.RunID, &item.NodeExecutionID,
		&item.NodeID, &item.TaskID, &item.ExecutionID, &item.AgentID, &item.AgentVersion,
		&item.WorkerID, &item.WorkerInstanceID, &item.NeoTaskInstanceID, &trust, &policy,
		&status, &item.Attempt, &item.FencingToken, &item.DispatchedAt, &item.AcceptDeadlineAt,
		&revision, &item.CreatedAt, &item.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: active assignment", ports.ErrNotFound)
		}
		return nil, fmt.Errorf("scan assignment: %w", err)
	}
	if revision <= 0 {
		return nil, fmt.Errorf("assignment %s: invalid persisted revision %d", item.ID, revision)
	}
	item.ExecutionTrust = decodeTrust(trust)
	if policy != nil {
		decoded, err := decodeSandboxPolicy(*policy)
		if err != nil {
			return nil, fmt.Errorf("assignment %s: %w", item.ID, err)
		}
		item.SandboxPolicy = decoded
	}
	item.Status = assignment.Status(status)
	item.Revision = uint64(revision)
	return &item, nil
}
