// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package executionapp 处理执行面确认与结果，并推进持久化 DAG。
package executionapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

const (
	// EventWorkflowSucceeded 表示运行全部节点成功。
	EventWorkflowSucceeded = "workflow.succeeded"
	// EventWorkflowFailed 表示运行因节点失败或拒绝而终止。
	EventWorkflowFailed = "workflow.failed"

	subjectWorkflow         = "workflow"
	defaultExecutionTimeout = 10 * time.Minute
)

// Service 消费执行面确认与结果，维护节点、运行与工作流状态。
type Service struct {
	tx             ports.Transactor
	ids            ports.IDGenerator
	clock          ports.Clock
	logger         *slog.Logger
	defaultTimeout time.Duration
}

// NewService 构造执行结果服务。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock) (*Service, error) {
	if tx == nil || ids == nil || clock == nil {
		return nil, errors.New("execution service: dependencies must not be nil")
	}
	return &Service{
		tx:             tx,
		ids:            ids,
		clock:          clock,
		logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		defaultTimeout: defaultExecutionTimeout,
	}, nil
}

// WithDefaultTimeout 覆盖未在节点上声明超时时的控制面执行超时。
func (s *Service) WithDefaultTimeout(timeout time.Duration) *Service {
	if timeout > 0 {
		s.defaultTimeout = timeout
	}
	return s
}

// WithLogger 注入结构化日志器；未注入时丢弃日志。
func (s *Service) WithLogger(logger *slog.Logger) *Service {
	if logger != nil {
		s.logger = logger
	}
	return s
}

// FailureInfo 描述运行失败的结构化原因。
type FailureInfo struct {
	Code   string
	Reason string
}

// AcknowledgementInput 是已通过 Schema 校验的授权确认。
type AcknowledgementInput struct {
	AssignmentID     string
	WorkerInstanceID string
	Status           string
	FencingToken     int64
	AcknowledgedAt   time.Time
	RejectionCode    string
	RejectionMessage string
}

// ProgressInput 是已通过 Schema 校验的执行进度。
type ProgressInput struct {
	ExecutionID     string
	TaskID          string
	ProgressPercent float64
	ProgressStage   string
	ProgressMessage string
	UpdatedAt       time.Time
	Sequence        int64
}

// ResultInput 是已通过 Schema 校验的执行结果。
type ResultInput struct {
	ExecutionID        string
	TaskID             string
	ResultStatus       string
	ReportedAt         time.Time
	SandboxAttestation *sandbox.Attestation
}

// HandleAcknowledgement 确认或拒绝授权；迟到、重复或不匹配的确认被忽略。
func (s *Service) HandleAcknowledgement(ctx context.Context, input AcknowledgementInput) (bool, error) {
	now := s.clock.Now()
	var applied bool
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, input.AssignmentID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if record.WorkerInstanceID != input.WorkerInstanceID || record.FencingToken != input.FencingToken {
			return nil
		}
		if record.Status != assignment.StatusPending {
			return nil
		}
		expectedRevision := record.Revision
		switch input.Status {
		case string(assignment.StatusAccepted):
			if err := record.Accept(now); err != nil {
				return err
			}
		case string(assignment.StatusRejected):
			if err := record.Reject(now); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: unknown acknowledgement status %q", ports.ErrInvalidMessage, input.Status)
		}
		if err := store.Assignments().Update(ctx, record, expectedRevision); err != nil {
			return err
		}
		applied = true
		if input.Status == string(assignment.StatusRejected) {
			reason := input.RejectionMessage
			if reason == "" {
				reason = "assignment rejected by execution plane"
			}
			s.logger.Warn("assignment rejected",
				"assignment_id", record.ID,
				"node_execution_id", record.NodeExecutionID,
				"worker_instance_id", record.WorkerInstanceID,
				"rejection_code", input.RejectionCode,
				"rejection_message", reason)
			return s.failRun(ctx, store, record, now, FailureInfo{
				Code:   input.RejectionCode,
				Reason: reason,
			})
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("handle assignment acknowledgement: %w", err)
	}
	return applied, nil
}

// ExpirePendingAssignments 撤销超过接受截止仍未确认的授权，并把节点退回 READY 等待重新匹配。
func (s *Service) ExpirePendingAssignments(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	now := s.clock.Now()
	expired := 0
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Assignments().ListPendingExpired(ctx, now, limit)
		if err != nil {
			return err
		}
		for _, record := range items {
			if record.Status != assignment.StatusPending {
				continue
			}
			expectedAssignment := record.Revision
			if err := record.Expire(now); err != nil {
				return err
			}
			if err := store.Assignments().Update(ctx, record, expectedAssignment); err != nil {
				return err
			}

			node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
			if err != nil {
				return err
			}
			if node.State == execution.NodeRunning && node.FencingToken == record.FencingToken {
				expectedNode := node.Revision
				if err := node.TransitionTo(execution.NodeReady, now); err != nil {
					return err
				}
				if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
					return err
				}
			}
			s.logger.Warn("assignment accept deadline expired",
				"assignment_id", record.ID,
				"node_execution_id", record.NodeExecutionID,
				"worker_instance_id", record.WorkerInstanceID,
				"accept_deadline_at", record.AcceptDeadlineAt)
			expired++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("expire pending assignments: %w", err)
	}
	return expired, nil
}

// ExpireStaleLeases 撤销租约已过期的 ACCEPTED 授权；节点仍有重试额度时安全退回 READY，否则终止运行。
func (s *Service) ExpireStaleLeases(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	now := s.clock.Now()
	expired := 0
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		listed, err := store.Assignments().ListAcceptedLeaseExpired(ctx, now, limit)
		if err != nil {
			return err
		}
		for _, candidate := range listed {
			record, err := store.Assignments().Get(ctx, candidate.ID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					continue
				}
				return err
			}
			if record.Status != assignment.StatusAccepted ||
				record.Lease.Status != assignment.LeaseActive ||
				record.Lease.ExpiresAt.After(now) {
				continue
			}
			expectedAssignment := record.Revision
			if err := record.ExpireLease(now); err != nil {
				return err
			}
			if err := store.Assignments().Update(ctx, record, expectedAssignment); err != nil {
				return err
			}

			node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
			if err != nil {
				return err
			}
			if node.State != execution.NodeRunning || node.FencingToken != record.FencingToken {
				s.logger.Warn("lease expired; node is not the current running generation",
					"assignment_id", record.ID,
					"node_execution_id", record.NodeExecutionID,
					"node_state", node.State,
					"fencing_token", record.FencingToken)
				expired++
				continue
			}

			if node.Attempt < node.MaxAttempts {
				expectedNode := node.Revision
				if err := node.ScheduleRetry(now, 0); err != nil {
					return err
				}
				if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
					return err
				}
				s.logger.Warn("lease expired; node requeued",
					"assignment_id", record.ID,
					"node_execution_id", record.NodeExecutionID,
					"attempt", node.Attempt,
					"max_attempts", node.MaxAttempts)
				expired++
				continue
			}

			s.logger.Warn("lease expired; node exhausted attempts",
				"assignment_id", record.ID,
				"node_execution_id", record.NodeExecutionID,
				"attempt", node.Attempt,
				"max_attempts", node.MaxAttempts)
			if err := s.failRun(ctx, store, record, now, FailureInfo{
				Code:   "LEASE_EXPIRED",
				Reason: "execution lease expired",
			}); err != nil {
				return err
			}
			expired++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("expire stale leases: %w", err)
	}
	return expired, nil
}

// ExpireTimedOutNodes 将超过节点超时的运行节点置为 TIMED_OUT，并终止所属运行。
func (s *Service) ExpireTimedOutNodes(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	now := s.clock.Now()
	timedOut := 0
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		listed, err := store.Nodes().ListTimedOut(ctx, now, s.defaultTimeout, limit)
		if err != nil {
			return err
		}
		for _, candidate := range listed {
			node, err := store.Nodes().Get(ctx, candidate.ID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					continue
				}
				return err
			}
			if node.State != execution.NodeRunning || node.StartedAt == nil {
				continue
			}
			run, err := store.Runs().GetByID(ctx, node.RunID)
			if err != nil {
				return err
			}
			if run.State != execution.RunRunning {
				continue
			}
			item, err := store.Workflows().Get(ctx, run.TenantID, run.WorkflowID)
			if err != nil {
				return err
			}
			expectedNode := node.Revision
			if err := node.TransitionTo(execution.NodeTimedOut, now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
				return err
			}
			s.logger.Warn("execution timeout exceeded",
				"run_id", run.ID,
				"node_execution_id", node.ID,
				"node_id", node.NodeID,
				"started_at", node.StartedAt,
				"timeout", node.Timeout,
				"default_timeout", s.defaultTimeout)
			if err := s.failRunWithReason(ctx, store, run, item, now, FailureInfo{
				Code:   "EXECUTION_TIMEOUT",
				Reason: "execution timeout exceeded",
			}); err != nil {
				return err
			}
			timedOut++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("expire timed out nodes: %w", err)
	}
	return timedOut, nil
}

// HandleProgress 记录执行进度；迟于结果或乱序的进度被忽略。
func (s *Service) HandleProgress(ctx context.Context, input ProgressInput) (bool, error) {
	var applied bool
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().GetByExecutionID(ctx, input.ExecutionID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if input.TaskID != "" && record.TaskID != input.TaskID {
			return nil
		}
		if record.Status != assignment.StatusAccepted {
			return nil
		}
		node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
		if err != nil {
			return err
		}
		if node.State != execution.NodeRunning || node.FencingToken != record.FencingToken {
			return nil
		}
		expected := node.Revision
		if !node.RecordProgress(input.ProgressPercent, input.ProgressStage, input.ProgressMessage, input.UpdatedAt, input.Sequence) {
			return nil
		}
		if err := store.Nodes().Update(ctx, node, expected); err != nil {
			return err
		}
		applied = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("handle execution progress: %w", err)
	}
	return applied, nil
}

// HandleResult 应用执行结果：成功推进下游，失败终止运行并撤销其他授权。
func (s *Service) HandleResult(ctx context.Context, input ResultInput) (bool, error) {
	now := s.clock.Now()
	var applied bool
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().GetByExecutionID(ctx, input.ExecutionID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if input.TaskID != "" && record.TaskID != input.TaskID {
			return nil
		}
		if record.Status != assignment.StatusAccepted {
			return nil
		}
		node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
		if err != nil {
			return err
		}
		if node.State != execution.NodeRunning || node.FencingToken != record.FencingToken {
			return nil
		}
		run, err := store.Runs().GetByID(ctx, record.RunID)
		if err != nil {
			return err
		}
		if run.State.Terminal() {
			return nil
		}
		item, err := store.Workflows().Get(ctx, record.TenantID, record.WorkflowID)
		if err != nil {
			return err
		}
		if cause := verifySandboxResult(record, node, input); cause != nil {
			applied = true
			return s.failSandboxVerification(ctx, store, record, node, run, item, cause, now)
		}
		if node.SandboxPolicy != nil && input.ResultStatus == string(execution.NodeSucceeded) {
			s.logger.Debug("sandbox attestation verified",
				"execution_id", record.ExecutionID,
				"assignment_id", record.ID)
		}

		expectedAssignment := record.Revision
		expectedNode := node.Revision
		if err := record.Complete(now); err != nil {
			return err
		}
		if err := store.Assignments().Update(ctx, record, expectedAssignment); err != nil {
			return err
		}

		switch input.ResultStatus {
		case string(execution.NodeSucceeded):
			if err := node.TransitionTo(execution.NodeSucceeded, now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
				return err
			}
			applied = true
			return s.advance(ctx, store, run, item, node, now)
		case string(execution.NodeFailed):
			if node.Attempt < node.MaxAttempts {
				if err := node.ScheduleRetry(now, node.RetryBackoff); err != nil {
					return err
				}
				if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
					return err
				}
				applied = true
				s.logger.Warn("execution retry scheduled",
					"execution_id", record.ExecutionID,
					"assignment_id", record.ID,
					"node_execution_id", node.ID,
					"attempt", node.Attempt,
					"max_attempts", node.MaxAttempts,
					"available_at", node.AvailableAt)
				return nil
			}
			if err := node.TransitionTo(execution.NodeFailed, now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
				return err
			}
			applied = true
			return s.failRunWithReason(ctx, store, run, item, now, FailureInfo{Reason: "execution failed"})
		default:
			return fmt.Errorf("%w: unknown result status %q", ports.ErrInvalidMessage, input.ResultStatus)
		}
	})
	if err != nil {
		return false, fmt.Errorf("handle execution result: %w", err)
	}
	return applied, nil
}

func (s *Service) advance(ctx context.Context, store ports.Store, run *execution.Run, item *workflow.Workflow, finished *execution.NodeExecution, now time.Time) error {
	graph, nodes, err := s.loadGraph(ctx, store, run)
	if err != nil {
		return err
	}
	byID := make(map[string]*execution.NodeExecution, len(nodes))
	for _, node := range nodes {
		byID[node.NodeID] = node
	}
	for _, successor := range graph.Successors(finished.NodeID) {
		if successor == dag.EndNodeID {
			continue
		}
		target, ok := byID[successor]
		if !ok || target.State != execution.NodePending {
			continue
		}
		ready := true
		for _, predecessor := range graph.Predecessors(successor) {
			if predecessor == dag.StartNodeID {
				continue
			}
			current, ok := byID[predecessor]
			if !ok || current.State != execution.NodeSucceeded {
				ready = false
				break
			}
		}
		if !ready {
			continue
		}
		expected := target.Revision
		if err := target.TransitionTo(execution.NodeReady, now); err != nil {
			return err
		}
		if err := store.Nodes().Update(ctx, target, expected); err != nil {
			return err
		}
	}

	allSucceeded := true
	for _, node := range nodes {
		if node.State != execution.NodeSucceeded {
			allSucceeded = false
			break
		}
	}
	if !allSucceeded {
		return nil
	}
	expectedRun := run.Revision
	if err := run.Finish(execution.RunSucceeded, now); err != nil {
		return err
	}
	if err := store.Runs().Update(ctx, run, expectedRun); err != nil {
		return err
	}
	if !item.Status.Terminal() {
		expectedWorkflow := item.Revision
		if err := item.TransitionTo(workflow.StatusSucceeded, now); err != nil {
			return err
		}
		if err := store.Workflows().Update(ctx, item, expectedWorkflow); err != nil {
			return err
		}
	}
	return s.appendWorkflowEvent(ctx, store, EventWorkflowSucceeded, item, run, now, nil)
}

func (s *Service) failRun(ctx context.Context, store ports.Store, record *assignment.Assignment, now time.Time, failure FailureInfo) error {
	run, err := store.Runs().GetByID(ctx, record.RunID)
	if err != nil {
		return err
	}
	item, err := store.Workflows().Get(ctx, record.TenantID, record.WorkflowID)
	if err != nil {
		return err
	}
	node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
	if err != nil {
		return err
	}
	if node.State == execution.NodeRunning {
		expected := node.Revision
		if err := node.TransitionTo(execution.NodeFailed, now); err != nil {
			return err
		}
		if err := store.Nodes().Update(ctx, node, expected); err != nil {
			return err
		}
	}
	return s.failRunWithReason(ctx, store, run, item, now, failure)
}

func (s *Service) failSandboxVerification(
	ctx context.Context,
	store ports.Store,
	record *assignment.Assignment,
	node *execution.NodeExecution,
	run *execution.Run,
	item *workflow.Workflow,
	cause error,
	now time.Time,
) error {
	expectedAssignment := record.Revision
	if err := record.Complete(now); err != nil {
		return err
	}
	if err := store.Assignments().Update(ctx, record, expectedAssignment); err != nil {
		return err
	}
	expectedNode := node.Revision
	if err := node.TransitionTo(execution.NodeFailed, now); err != nil {
		return err
	}
	if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
		return err
	}
	s.logger.Warn("sandbox attestation rejected",
		"execution_id", record.ExecutionID,
		"assignment_id", record.ID,
		"node_execution_id", record.NodeExecutionID,
		"trust", record.ExecutionTrust,
		"reason", cause.Error())
	return s.failRunWithReason(ctx, store, run, item, now, FailureInfo{
		Code:   "SANDBOX_ATTESTATION_INVALID",
		Reason: cause.Error(),
	})
}

func verifySandboxResult(record *assignment.Assignment, node *execution.NodeExecution, input ResultInput) error {
	policy := node.SandboxPolicy
	if policy == nil {
		policy = record.SandboxPolicy
	}
	if policy == nil || input.ResultStatus != string(execution.NodeSucceeded) {
		return nil
	}
	if input.SandboxAttestation == nil {
		return fmt.Errorf("sandbox attestation is required for sandboxed execution")
	}
	return sandbox.VerifyAttestation(*policy, *input.SandboxAttestation)
}

// FailRunForControl 在控制命令被拒绝、失败或过期后 fail-closed 终止运行。
// 调用方必须已在同一事务中完成控制记录更新。
func (s *Service) FailRunForControl(ctx context.Context, store ports.Store, runID, code, reason string) error {
	run, err := store.Runs().GetByID(ctx, runID)
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		return err
	}
	if run.State.Terminal() {
		return nil
	}
	item, err := store.Workflows().Get(ctx, run.TenantID, run.WorkflowID)
	if err != nil {
		return err
	}
	s.logger.Warn("control command failed; terminating run",
		"run_id", run.ID,
		"code", code,
		"reason", reason)
	return s.failRunWithReason(ctx, store, run, item, s.clock.Now(), FailureInfo{Code: code, Reason: reason})
}

func (s *Service) failRunWithReason(ctx context.Context, store ports.Store, run *execution.Run, item *workflow.Workflow, now time.Time, failure FailureInfo) error {
	assignments, err := store.Assignments().ListActiveByRun(ctx, run.ID)
	if err != nil {
		return err
	}
	for _, record := range assignments {
		expected := record.Revision
		if err := record.Revoke(now); err != nil {
			return err
		}
		if err := store.Assignments().Update(ctx, record, expected); err != nil {
			return err
		}
	}
	nodes, err := store.Nodes().ListByRun(ctx, run.ID)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if node.State.Terminal() {
			continue
		}
		expected := node.Revision
		if err := node.Cancel(now); err != nil {
			return err
		}
		if err := store.Nodes().Update(ctx, node, expected); err != nil {
			return err
		}
	}
	expectedRun := run.Revision
	if err := run.Finish(execution.RunFailed, now); err != nil {
		return err
	}
	if err := store.Runs().Update(ctx, run, expectedRun); err != nil {
		return err
	}
	if !item.Status.Terminal() {
		expectedWorkflow := item.Revision
		if err := item.TransitionTo(workflow.StatusFailed, now); err != nil {
			return err
		}
		if err := store.Workflows().Update(ctx, item, expectedWorkflow); err != nil {
			return err
		}
	}
	return s.appendWorkflowEvent(ctx, store, EventWorkflowFailed, item, run, now, &failure)
}

func (s *Service) loadGraph(ctx context.Context, store ports.Store, run *execution.Run) (*dag.Graph, []*execution.NodeExecution, error) {
	version, err := strconv.ParseUint(run.DefinitionVersion, 10, 64)
	if err != nil {
		return nil, nil, fmt.Errorf("run %s: invalid definition version %q: %w", run.ID, run.DefinitionVersion, err)
	}
	snapshot, err := store.Definitions().Get(ctx, run.WorkflowID, version)
	if err != nil {
		return nil, nil, err
	}
	graph, err := dag.New(snapshot.Nodes, snapshot.Edges)
	if err != nil {
		return nil, nil, err
	}
	nodes, err := store.Nodes().ListByRun(ctx, run.ID)
	if err != nil {
		return nil, nil, err
	}
	return graph, nodes, nil
}

func (s *Service) appendWorkflowEvent(ctx context.Context, store ports.Store, eventType string, item *workflow.Workflow, run *execution.Run, now time.Time, failure *FailureInfo) error {
	eventID, err := s.ids.New()
	if err != nil {
		return fmt.Errorf("generate event id: %w", err)
	}
	code := ""
	reason := ""
	if failure != nil {
		code = failure.Code
		reason = failure.Reason
	}
	payload, err := json.Marshal(struct {
		WorkflowID    string          `json:"workflow_id"`
		RunID         string          `json:"run_id"`
		TenantID      string          `json:"tenant_id"`
		Status        workflow.Status `json:"status"`
		RejectionCode string          `json:"rejection_code,omitempty"`
		Reason        string          `json:"reason,omitempty"`
	}{
		WorkflowID:    item.ID,
		RunID:         run.ID,
		TenantID:      item.TenantID,
		Status:        item.Status,
		RejectionCode: code,
		Reason:        reason,
	})
	if err != nil {
		return fmt.Errorf("encode event payload: %w", err)
	}
	return store.Outbox().Append(ctx, ports.OutboxMessage{
		ID:          eventID,
		Type:        eventType,
		SubjectType: subjectWorkflow,
		SubjectID:   item.ID,
		OccurredAt:  now.UTC(),
		Payload:     payload,
	})
}
