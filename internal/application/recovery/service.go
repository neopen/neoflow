// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package recoveryapp 校验检查点上报并生成控制面确认。
package recoveryapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/protocol"
)

const (
	checkpointStatusAccepted = "ACCEPTED"
	checkpointStatusRejected = "REJECTED"

	codeExecutionMismatch      = "EXECUTION_MISMATCH"
	codeFencingTokenMismatch   = "FENCING_TOKEN_MISMATCH"
	codeAssignmentNotActive    = "ASSIGNMENT_NOT_ACTIVE"
	codeLeaseExpired           = "LEASE_EXPIRED"
	codeExecutionNotRunning    = "EXECUTION_NOT_RUNNING"
	codeCheckpointConflict     = "CHECKPOINT_CONFLICT"
	codeCheckpointStale        = "CHECKPOINT_STALE"
	codeCheckpointVersion      = "CHECKPOINT_VERSION_REGRESSION"
	subjectCheckpoint          = "checkpoint"
	subjectRecovery            = "recovery"
	errorCategoryAuthorization = "AUTHORIZATION"
	errorCategoryValidation    = "VALIDATION"
	errorCategoryPermanent     = "PERMANENT"
	severityError              = "ERROR"
	severityWarning            = "WARNING"
)

// CheckpointInput 是已通过 Schema 校验的检查点上报。
type CheckpointInput struct {
	ReportID     string
	CheckpointID string
	ExecutionID  string
	AssignmentID string
	FencingToken int64
	Sequence     int64
	StateVersion int64
	Resource     json.RawMessage
	CreatedAt    time.Time
}

// CheckpointResult 是检查点上报的处理结论。
type CheckpointResult struct {
	Applied   bool
	Status    string
	ErrorCode string
	Message   string
}

// NodeDispatcher 在调用方事务内完成恢复重排的派发，由调度器实现。
type NodeDispatcher interface {
	HasDispatchCandidate(ctx context.Context, store ports.Store, nodeExecutionID, excludeAssignmentID string) (bool, error)
	DispatchNodeInStore(ctx context.Context, store ports.Store, nodeExecutionID string) (*assignment.Assignment, bool, error)
}

// RunAborter 在人工恢复被中止后终止运行；执行服务实现。
type RunAborter interface {
	FailRunForManualRecovery(ctx context.Context, store ports.Store, runID, reason string) error
}

// ManualRecoveryAction 是操作员对未完成人工恢复记录的闭环动作。
type ManualRecoveryAction string

// 人工恢复闭环动作。
const (
	ManualActionRequeue ManualRecoveryAction = "REQUEUE"
	ManualActionAbort   ManualRecoveryAction = "ABORT"
)

var (
	// ErrRecoveryInvalidInput 表示人工恢复闭环请求参数不完整。
	ErrRecoveryInvalidInput = errors.New("recovery: invalid manual recovery input")
	// ErrRecoveryNotManual 表示记录并非人工恢复记录。
	ErrRecoveryNotManual = errors.New("recovery: record is not a manual recovery")
	// ErrRecoveryClosed 表示人工恢复记录已以不同结果闭环。
	ErrRecoveryClosed = errors.New("recovery: manual recovery is already resolved")
	// ErrRecoveryNotActionable 表示运行、节点或授权状态不允许重排。
	ErrRecoveryNotActionable = errors.New("recovery: manual recovery cannot be requeued in current state")
	// ErrRecoveryNoCandidate 表示当前没有可派发的 Worker。
	ErrRecoveryNoCandidate = errors.New("recovery: no dispatch candidate available")
	// ErrRecoveryCheckpointIncompatible 表示活动检查点不兼容，不能重排。
	ErrRecoveryCheckpointIncompatible = errors.New("recovery: recovery checkpoint is incompatible")
	// ErrRecoveryAborterUnavailable 表示服务未配置运行终止端口。
	ErrRecoveryAborterUnavailable = errors.New("recovery: run aborter is not configured")
)

// Service 消费检查点引用并把确认写入 Outbox。
type Service struct {
	tx         ports.Transactor
	ids        ports.IDGenerator
	clock      ports.Clock
	dispatcher NodeDispatcher
	aborter    RunAborter
}

// NewService 构造检查点服务。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock, dispatcher NodeDispatcher) (*Service, error) {
	if tx == nil || ids == nil || clock == nil || dispatcher == nil {
		return nil, errors.New("recovery service: dependencies must not be nil")
	}
	return &Service{tx: tx, ids: ids, clock: clock, dispatcher: dispatcher}, nil
}

// WithRunAborter 注入人工恢复中止时的运行终止端口。
func (s *Service) WithRunAborter(aborter RunAborter) *Service {
	s.aborter = aborter
	return s
}

// ResolveManualInput 是操作员闭环人工恢复记录的输入。
type ResolveManualInput struct {
	TenantID   string
	WorkflowID string
	RunID      string
	RecoveryID string
	Action     ManualRecoveryAction
	Message    string
}

// ResolveManualResult 是人工恢复闭环结果；重复提交相同动作幂等返回已闭环记录。
type ResolveManualResult struct {
	Recovery *recovery.Record
	Applied  bool
}

// ListRecoveries 返回运行内的恢复审计记录，按创建时间升序。
func (s *Service) ListRecoveries(ctx context.Context, tenantID, workflowID, runID string) ([]*recovery.Record, error) {
	tenantID = strings.TrimSpace(tenantID)
	workflowID = strings.TrimSpace(workflowID)
	runID = strings.TrimSpace(runID)
	if tenantID == "" || workflowID == "" || runID == "" {
		return nil, fmt.Errorf("%w: tenant_id, workflow_id and run_id must not be empty", ErrRecoveryInvalidInput)
	}
	var items []*recovery.Record
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if _, err := store.Runs().Get(ctx, tenantID, workflowID, runID); err != nil {
			return err
		}
		listed, err := store.Recoveries().ListByRun(ctx, runID)
		if err != nil {
			return err
		}
		items = listed
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list recovery records: %w", err)
	}
	return items, nil
}

// GetRecovery 返回运行内单条恢复审计记录。
func (s *Service) GetRecovery(ctx context.Context, tenantID, workflowID, runID, recoveryID string) (*recovery.Record, error) {
	tenantID = strings.TrimSpace(tenantID)
	workflowID = strings.TrimSpace(workflowID)
	runID = strings.TrimSpace(runID)
	recoveryID = strings.TrimSpace(recoveryID)
	if tenantID == "" || workflowID == "" || runID == "" || recoveryID == "" {
		return nil, fmt.Errorf("%w: tenant_id, workflow_id, run_id and recovery_id must not be empty", ErrRecoveryInvalidInput)
	}
	var item *recovery.Record
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if _, err := store.Runs().Get(ctx, tenantID, workflowID, runID); err != nil {
			return err
		}
		loaded, err := store.Recoveries().Get(ctx, recoveryID)
		if err != nil {
			return err
		}
		if loaded.TenantID != tenantID || loaded.WorkflowID != workflowID || loaded.RunID != runID {
			return fmt.Errorf("%w: recovery record %s", ports.ErrNotFound, recoveryID)
		}
		item = loaded
		return nil
	}); err != nil {
		return nil, fmt.Errorf("get recovery record: %w", err)
	}
	return item, nil
}

// ResolveManual 以受控操作员动作闭环未完成的人工恢复记录。
// REQUEUE 撤销旧授权并派发新代际；ABORT 终止运行并中止运行内其他未完成人工恢复记录。
func (s *Service) ResolveManual(ctx context.Context, input ResolveManualInput) (ResolveManualResult, error) {
	input.TenantID = strings.TrimSpace(input.TenantID)
	input.WorkflowID = strings.TrimSpace(input.WorkflowID)
	input.RunID = strings.TrimSpace(input.RunID)
	input.RecoveryID = strings.TrimSpace(input.RecoveryID)
	input.Message = strings.TrimSpace(input.Message)
	if input.TenantID == "" || input.WorkflowID == "" || input.RunID == "" || input.RecoveryID == "" {
		return ResolveManualResult{}, fmt.Errorf("%w: tenant_id, workflow_id, run_id and recovery_id must not be empty", ErrRecoveryInvalidInput)
	}
	if input.Action != ManualActionRequeue && input.Action != ManualActionAbort {
		return ResolveManualResult{}, fmt.Errorf("%w: unsupported action %q", ErrRecoveryInvalidInput, input.Action)
	}

	var result ResolveManualResult
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		run, err := store.Runs().Get(ctx, input.TenantID, input.WorkflowID, input.RunID)
		if err != nil {
			return err
		}
		record, err := store.Recoveries().Get(ctx, input.RecoveryID)
		if err != nil {
			return err
		}
		if record.TenantID != input.TenantID || record.WorkflowID != input.WorkflowID || record.RunID != input.RunID {
			return fmt.Errorf("%w: recovery record %s", ports.ErrNotFound, input.RecoveryID)
		}
		if record.Decision != recovery.DecisionManual {
			return fmt.Errorf("%w: recovery %s decision is %s", ErrRecoveryNotManual, record.ID, record.Decision)
		}
		if record.Status != recovery.RecordInProgress {
			switch {
			case input.Action == ManualActionRequeue && record.Status == recovery.RecordCompleted:
				result = ResolveManualResult{Recovery: record, Applied: false}
				return nil
			case input.Action == ManualActionAbort && record.Status == recovery.RecordAborted:
				result = ResolveManualResult{Recovery: record, Applied: false}
				return nil
			default:
				return fmt.Errorf("%w: recovery %s is %s", ErrRecoveryClosed, record.ID, record.Status)
			}
		}

		now := s.clock.Now().UTC()
		switch input.Action {
		case ManualActionRequeue:
			resolved, err := s.resolveManualRequeue(ctx, store, run, record, input.Message, now)
			if err != nil {
				return err
			}
			result = ResolveManualResult{Recovery: resolved, Applied: true}
		case ManualActionAbort:
			resolved, err := s.resolveManualAbort(ctx, store, run, record, input.Message, now)
			if err != nil {
				return err
			}
			result = ResolveManualResult{Recovery: resolved, Applied: true}
		}
		return nil
	}); err != nil {
		return ResolveManualResult{}, fmt.Errorf("resolve manual recovery: %w", err)
	}
	return result, nil
}

func (s *Service) resolveManualRequeue(
	ctx context.Context,
	store ports.Store,
	run *execution.Run,
	item *recovery.Record,
	note string,
	now time.Time,
) (*recovery.Record, error) {
	old, err := store.Assignments().Get(ctx, item.AssignmentID)
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return nil, fmt.Errorf("%w: assignment %s no longer exists", ErrRecoveryNotActionable, item.AssignmentID)
		}
		return nil, err
	}
	node, err := store.Nodes().Get(ctx, item.NodeExecutionID)
	if err != nil {
		return nil, err
	}
	if !canManualRequeue(run, node, old, item) {
		return nil, fmt.Errorf("%w: run %s is %s, node %s is %s, assignment %s is %s, attempt %d/%d",
			ErrRecoveryNotActionable, run.ID, run.State, node.ID, node.State, old.ID, old.Status,
			node.Attempt, node.MaxAttempts)
	}
	checkpoint, err := store.Checkpoints().LatestByNodeExecution(ctx, node.ID)
	if err != nil && !errors.Is(err, ports.ErrNotFound) {
		return nil, err
	}
	if checkpoint != nil {
		if reason := checkpointIncompatibility(checkpoint, old, node, run); reason != "" {
			return nil, fmt.Errorf("%w: %s", ErrRecoveryCheckpointIncompatible, reason)
		}
	}
	available, err := s.dispatcher.HasDispatchCandidate(ctx, store, node.ID, old.ID)
	if err != nil {
		return nil, err
	}
	if !available {
		return nil, fmt.Errorf("%w: node execution %s", ErrRecoveryNoCandidate, node.ID)
	}
	newAssignmentID, newFencingToken, err := s.requeue(ctx, store, old, node, now)
	if err != nil {
		return nil, err
	}
	if newAssignmentID == "" || newFencingToken <= 0 {
		return nil, fmt.Errorf("%w: dispatch returned no assignment for node execution %s", ErrRecoveryNoCandidate, node.ID)
	}
	expected := item.Revision
	if err := item.ResolveRetry(newAssignmentID, newFencingToken, now, note); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRecoveryNotActionable, err)
	}
	if err := store.Recoveries().Update(ctx, item, expected); err != nil {
		return nil, err
	}
	return item, nil
}

func (s *Service) resolveManualAbort(
	ctx context.Context,
	store ports.Store,
	run *execution.Run,
	item *recovery.Record,
	note string,
	now time.Time,
) (*recovery.Record, error) {
	if !run.State.Terminal() {
		if s.aborter == nil {
			return nil, ErrRecoveryAborterUnavailable
		}
		reason := note
		if reason == "" {
			reason = "manual recovery " + item.ID + " aborted"
		}
		if err := s.aborter.FailRunForManualRecovery(ctx, store, run.ID, reason); err != nil {
			return nil, err
		}
	}
	expected := item.Revision
	if err := item.ResolveAbort(now, note); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRecoveryNotActionable, err)
	}
	if err := store.Recoveries().Update(ctx, item, expected); err != nil {
		return nil, err
	}
	records, err := store.Recoveries().ListByRun(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	for _, other := range records {
		if other.ID == item.ID || other.Decision != recovery.DecisionManual ||
			other.Status != recovery.RecordInProgress {
			continue
		}
		expectedOther := other.Revision
		if err := other.ResolveAbort(now, "run terminated by manual recovery "+item.ID); err != nil {
			return nil, err
		}
		if err := store.Recoveries().Update(ctx, other, expectedOther); err != nil {
			return nil, err
		}
	}
	return item, nil
}

func canManualRequeue(
	run *execution.Run,
	node *execution.NodeExecution,
	old *assignment.Assignment,
	item *recovery.Record,
) bool {
	return run.State == execution.RunRunning &&
		node.State == execution.NodeRunning &&
		node.FencingToken == old.FencingToken &&
		old.FencingToken == item.PreviousFencingToken &&
		old.NodeExecutionID == node.ID &&
		old.RunID == run.ID &&
		old.Active() &&
		node.Attempt < node.MaxAttempts
}

// HandleCheckpoint 校验授权代际与序号，持久化检查点并生成幂等确认。
func (s *Service) HandleCheckpoint(ctx context.Context, input CheckpointInput) (CheckpointResult, error) {
	if input.ReportID == "" || input.CheckpointID == "" {
		return CheckpointResult{}, fmt.Errorf("%w: report_id and checkpoint_id must not be empty", ports.ErrInvalidMessage)
	}
	now := s.clock.Now().UTC()
	var result CheckpointResult
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, input.AssignmentID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return fmt.Errorf("%w: checkpoint %s references unknown assignment %s",
					ports.ErrInvalidMessage, input.CheckpointID, input.AssignmentID)
			}
			return err
		}

		reject := func(code, category, severity, message string) error {
			result = CheckpointResult{Status: checkpointStatusRejected, ErrorCode: code, Message: message}
			return s.appendAcknowledgement(ctx, store, record, input, result, category, severity, now)
		}

		existing, err := store.Checkpoints().Get(ctx, input.CheckpointID)
		if err != nil && !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if existing != nil {
			if !existing.SameReport(input.ExecutionID, input.AssignmentID, input.FencingToken, input.Sequence, input.StateVersion, input.Resource) {
				return reject(codeCheckpointConflict, errorCategoryValidation, severityError,
					"checkpoint id was already used with different content")
			}
			result = CheckpointResult{Applied: true, Status: checkpointStatusAccepted}
			return s.appendAcknowledgement(ctx, store, record, input, result, "", "", now)
		}

		if record.ExecutionID != input.ExecutionID {
			return reject(codeExecutionMismatch, errorCategoryAuthorization, severityError,
				"checkpoint execution does not match the active assignment")
		}
		if record.FencingToken != input.FencingToken {
			return reject(codeFencingTokenMismatch, errorCategoryAuthorization, severityError,
				"checkpoint fencing token is stale")
		}
		if record.Status != assignment.StatusAccepted {
			return reject(codeAssignmentNotActive, errorCategoryAuthorization, severityError,
				"assignment is no longer accepted")
		}
		if record.Lease.Status != assignment.LeaseActive || !record.Lease.ExpiresAt.After(now) {
			return reject(codeLeaseExpired, errorCategoryAuthorization, severityError,
				"execution lease has expired")
		}
		node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
		if err != nil {
			return err
		}
		if node.State != execution.NodeRunning || node.FencingToken != input.FencingToken {
			return reject(codeExecutionNotRunning, errorCategoryAuthorization, severityError,
				"execution is not the current running generation")
		}

		latest, err := store.Checkpoints().LatestByExecution(ctx, input.ExecutionID)
		if err != nil && !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if latest != nil && input.Sequence <= latest.Sequence {
			return reject(codeCheckpointStale, errorCategoryPermanent, severityWarning,
				"checkpoint sequence is not newer than the latest accepted checkpoint")
		}
		if latest != nil && input.StateVersion < latest.StateVersion {
			return reject(codeCheckpointVersion, errorCategoryPermanent, severityWarning,
				"checkpoint state version regressed below the latest accepted checkpoint")
		}

		item, err := recovery.NewCheckpoint(recovery.NewCheckpointParams{
			ID:              input.CheckpointID,
			ExecutionID:     record.ExecutionID,
			AssignmentID:    record.ID,
			NodeExecutionID: record.NodeExecutionID,
			RunID:           record.RunID,
			TenantID:        record.TenantID,
			WorkflowID:      record.WorkflowID,
			FencingToken:    input.FencingToken,
			Sequence:        input.Sequence,
			StateVersion:    input.StateVersion,
			Resource:        input.Resource,
			CreatedAt:       input.CreatedAt,
			ReceivedAt:      now,
		})
		if err != nil {
			return fmt.Errorf("build checkpoint %s: %w", input.CheckpointID, err)
		}
		if err := store.Checkpoints().SupersedeActiveByNodeExecution(
			ctx, record.NodeExecutionID, item.ID, now); err != nil {
			return err
		}
		if err := store.Checkpoints().Create(ctx, item); err != nil {
			return err
		}
		result = CheckpointResult{Applied: true, Status: checkpointStatusAccepted}
		return s.appendAcknowledgement(ctx, store, record, input, result, "", "", now)
	})
	if err != nil {
		return CheckpointResult{}, fmt.Errorf("handle checkpoint: %w", err)
	}
	return result, nil
}

type acknowledgementDocument struct {
	ReportID       string                `json:"report_id"`
	CheckpointID   string                `json:"checkpoint_id"`
	ExecutionID    string                `json:"execution_id"`
	AssignmentID   string                `json:"assignment_id"`
	FencingToken   int64                 `json:"fencing_token"`
	Status         string                `json:"status"`
	Error          *acknowledgementError `json:"error,omitempty"`
	AcknowledgedAt time.Time             `json:"acknowledged_at"`
}

type acknowledgementError struct {
	Code           string                        `json:"error_code"`
	Category       string                        `json:"error_category"`
	Message        string                        `json:"message"`
	OccurredAt     time.Time                     `json:"occurred_at"`
	Classification acknowledgementClassification `json:"classification"`
}

type acknowledgementClassification struct {
	Category  string `json:"error_category"`
	Severity  string `json:"severity"`
	Retryable bool   `json:"retryable"`
}

// RecoveryRequestInput 是已通过 Schema 校验的恢复请求。
type RecoveryRequestInput struct {
	RequestID        string
	ExecutionID      string
	TaskID           string
	NodeExecutionID  string
	AssignmentID     string
	WorkerInstanceID string
	Reason           string
	Message          string
	CheckpointID     string
	ObservedAt       *time.Time
	RequestedAt      time.Time
	ForceManual      bool
}

// RecoveryResult 是恢复请求的处理结论。
type RecoveryResult struct {
	Applied         bool
	Decision        recovery.Decision
	Status          recovery.RecordStatus
	RecoveryID      string
	DecisionID      string
	CheckpointID    string
	NewAssignmentID string
	NewFencingToken int64
}

// HandleRecoveryRequest 记录恢复请求并作出决策。
// 已终态执行直接中止；仅当 Agent 声明 SAFE、尝试次数未耗尽且存在可派发 Worker 时自动重排。
func (s *Service) HandleRecoveryRequest(ctx context.Context, input RecoveryRequestInput) (RecoveryResult, error) {
	if input.RequestID == "" || input.ExecutionID == "" || input.NodeExecutionID == "" {
		return RecoveryResult{}, fmt.Errorf("%w: request_id, execution_id and node_execution_id must not be empty", ports.ErrInvalidMessage)
	}
	now := s.clock.Now().UTC()
	var result RecoveryResult
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		existing, err := store.Recoveries().GetByRequestID(ctx, input.RequestID)
		if err != nil && !errors.Is(err, ports.ErrNotFound) {
			return err
		}
		if existing != nil {
			result = RecoveryResult{
				Decision: existing.Decision, Status: existing.Status,
				RecoveryID: existing.ID, DecisionID: existing.DecisionID,
				CheckpointID:    existing.CheckpointID,
				NewAssignmentID: existing.NewAssignmentID, NewFencingToken: existing.NewFencingToken,
			}
			return s.appendRecoveryDecision(ctx, store, existing, now)
		}

		record, err := s.findAssignment(ctx, store, input)
		if err != nil {
			return err
		}
		node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
		if err != nil {
			return err
		}
		run, err := store.Runs().GetByID(ctx, record.RunID)
		if err != nil {
			return err
		}
		safety, err := s.replaySafety(ctx, store, record)
		if err != nil {
			return err
		}

		openManual, err := store.Recoveries().HasOpenManualByNodeExecution(ctx, node.ID)
		if err != nil {
			return err
		}

		checkpointID := input.CheckpointID
		checkpointIncompatible := ""
		var checkpoint *recovery.Checkpoint
		if checkpointID != "" {
			loaded, err := store.Checkpoints().Get(ctx, checkpointID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					checkpointIncompatible = "referenced checkpoint does not exist"
				} else {
					return err
				}
			} else {
				checkpoint = loaded
			}
		} else {
			loaded, err := store.Checkpoints().LatestByNodeExecution(ctx, node.ID)
			if err != nil && !errors.Is(err, ports.ErrNotFound) {
				return err
			}
			if loaded != nil {
				checkpoint = loaded
				checkpointID = loaded.ID
			}
		}
		if checkpoint != nil {
			if reason := checkpointIncompatibility(checkpoint, record, node, run); reason != "" {
				checkpointIncompatible = reason
			}
		}

		message := input.Message
		if checkpointIncompatible != "" {
			if message != "" {
				message += "; "
			}
			message += "checkpoint incompatible: " + checkpointIncompatible
		}

		decision := recovery.DecisionManual
		status := recovery.RecordInProgress
		var (
			newAssignmentID string
			newFencingToken int64
			completedAt     *time.Time
		)
		switch {
		case run.State.Terminal() || node.State.Terminal():
			decision = recovery.DecisionAbort
			status = recovery.RecordAborted
			completedAt = &now
		case safety.AllowsAutomaticReplay() && !input.ForceManual && !openManual &&
			checkpointIncompatible == "" && canAutoRequeue(record, node, run):
			available, err := s.dispatcher.HasDispatchCandidate(ctx, store, node.ID, record.ID)
			if err != nil {
				return err
			}
			if available {
				assignmentID, fencingToken, err := s.requeue(ctx, store, record, node, now)
				if err != nil {
					return err
				}
				if assignmentID != "" {
					decision = recovery.DecisionRequeue
					status = recovery.RecordCompleted
					completedAt = &now
					newAssignmentID = assignmentID
					newFencingToken = fencingToken
				}
			}
		}

		decidedAt := now
		recoveryID, err := s.ids.New()
		if err != nil {
			return fmt.Errorf("generate recovery id: %w", err)
		}
		decisionID, err := s.ids.New()
		if err != nil {
			return fmt.Errorf("generate recovery decision id: %w", err)
		}
		item, err := recovery.NewRecord(recovery.NewRecordParams{
			ID: recoveryID, RequestID: input.RequestID, DecisionID: decisionID,
			TenantID: record.TenantID, WorkflowID: record.WorkflowID, RunID: record.RunID,
			ExecutionID: record.ExecutionID, NodeExecutionID: record.NodeExecutionID,
			AssignmentID: record.ID, WorkerInstanceID: record.WorkerInstanceID,
			Reason: input.Reason, Message: message, CheckpointID: checkpointID,
			Decision: decision, Status: status, ReplaySafety: safety,
			PreviousFencingToken: record.FencingToken,
			NewAssignmentID:      newAssignmentID,
			NewFencingToken:      newFencingToken,
			CreatedAt:            now, DecidedAt: &decidedAt, CompletedAt: completedAt,
		})
		if err != nil {
			return fmt.Errorf("build recovery record: %w", err)
		}
		if err := store.Recoveries().Create(ctx, item); err != nil {
			return err
		}
		if err := s.appendRecoveryDecision(ctx, store, item, now); err != nil {
			return err
		}
		result = RecoveryResult{
			Applied: true, Decision: item.Decision, Status: item.Status,
			RecoveryID: item.ID, DecisionID: item.DecisionID, CheckpointID: item.CheckpointID,
			NewAssignmentID: item.NewAssignmentID, NewFencingToken: item.NewFencingToken,
		}
		return nil
	})
	if err != nil {
		return RecoveryResult{}, fmt.Errorf("handle recovery request: %w", err)
	}
	return result, nil
}

// ReconcileSummary 汇总一次 Worker 失联对账的处理结果。
type ReconcileSummary struct {
	Assignments int
	Requeued    int
	Manual      int
	Aborted     int
	Failed      int
}

// ReconcileWorker 对心跳过期 Worker 的已接受授权逐条执行恢复决策。
// 请求标识由授权派生，重复对账返回既有审计记录，不重复创建授权。
func (s *Service) ReconcileWorker(ctx context.Context, workerInstanceID string) (ReconcileSummary, error) {
	summary := ReconcileSummary{}
	if workerInstanceID == "" {
		return summary, fmt.Errorf("%w: worker instance id must not be empty", ports.ErrInvalidMessage)
	}
	var assignments []*assignment.Assignment
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Assignments().ListAcceptedByWorkerInstance(ctx, workerInstanceID)
		assignments = items
		return err
	}); err != nil {
		return summary, fmt.Errorf("list accepted assignments for worker %s: %w", workerInstanceID, err)
	}

	summary.Assignments = len(assignments)
	now := s.clock.Now().UTC()
	var failures []error
	for _, record := range assignments {
		result, err := s.HandleRecoveryRequest(ctx, RecoveryRequestInput{
			RequestID: "reconcile-" + record.ID, ExecutionID: record.ExecutionID,
			TaskID: record.TaskID, NodeExecutionID: record.NodeExecutionID,
			AssignmentID: record.ID, WorkerInstanceID: workerInstanceID,
			Reason: "WORKER_UNREACHABLE", Message: "worker heartbeat expired; reconciling accepted assignment",
			ObservedAt: &now, RequestedAt: now,
		})
		if err != nil {
			summary.Failed++
			failures = append(failures, fmt.Errorf("reconcile assignment %s: %w", record.ID, err))
			continue
		}
		switch result.Decision {
		case recovery.DecisionRequeue:
			summary.Requeued++
		case recovery.DecisionManual:
			summary.Manual++
		case recovery.DecisionAbort:
			summary.Aborted++
		case recovery.DecisionRetry, recovery.DecisionFail:
		}
	}
	return summary, errors.Join(failures...)
}

// InventoryExecution 是执行面上报的单条执行快照。
type InventoryExecution struct {
	TaskID       string
	ExecutionID  string
	AssignmentID string
	FencingToken int64
	State        string
	CheckpointID string
	Message      string
	UpdatedAt    *time.Time
}

// InventoryInput 是已通过 Schema 校验的执行状态清单。
type InventoryInput struct {
	InventoryID       string
	WorkerInstanceID  string
	NeoTaskInstanceID string
	ReportedAt        time.Time
	Executions        []InventoryExecution
}

// InventoryResult 汇总清单对账结果。
type InventoryResult struct {
	Assignments  int
	Acknowledged int
	Missing      int
	Terminal     int
	Mismatched   int
	Requeued     int
	Manual       int
	Aborted      int
	Existing     int
	Ignored      int
	Failed       int
}

// ReconcileInventory 将 Worker 本地执行清单与活动授权对账：
// 缺失授权按 ReplaySafety 重排或转人工；终态/代际冲突只转人工，绝不自动重放。
func (s *Service) ReconcileInventory(ctx context.Context, input InventoryInput) (InventoryResult, error) {
	result := InventoryResult{}
	if input.InventoryID == "" || input.WorkerInstanceID == "" {
		return result, fmt.Errorf("%w: inventory_id and worker_instance_id must not be empty", ports.ErrInvalidMessage)
	}
	if input.ReportedAt.IsZero() {
		return result, fmt.Errorf("%w: reported_at must not be zero", ports.ErrInvalidMessage)
	}
	inventory := make(map[string]InventoryExecution, len(input.Executions))
	for _, item := range input.Executions {
		if item.AssignmentID == "" || item.ExecutionID == "" || item.TaskID == "" || item.FencingToken <= 0 {
			return result, fmt.Errorf("%w: inventory entry is missing identity or fencing token", ports.ErrInvalidMessage)
		}
		if !validInventoryState(item.State) {
			return result, fmt.Errorf("%w: unknown inventory state %q", ports.ErrInvalidMessage, item.State)
		}
		if _, exists := inventory[item.AssignmentID]; exists {
			return result, fmt.Errorf("%w: duplicate inventory assignment %s", ports.ErrInvalidMessage, item.AssignmentID)
		}
		inventory[item.AssignmentID] = item
	}

	var assignments, pending []*assignment.Assignment
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		worker, err := store.Workers().Get(ctx, input.WorkerInstanceID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return fmt.Errorf("%w: inventory references unknown worker %s", ports.ErrInvalidMessage, input.WorkerInstanceID)
			}
			return err
		}
		if input.NeoTaskInstanceID != "" && worker.NeoTaskInstanceID != input.NeoTaskInstanceID {
			return fmt.Errorf("%w: inventory neotask instance does not match worker", ports.ErrInvalidMessage)
		}
		items, err := store.Assignments().ListAcceptedByWorkerInstance(ctx, input.WorkerInstanceID)
		if err != nil {
			return err
		}
		assignments = items
		pendingItems, err := store.Assignments().ListPendingByWorkerInstance(ctx, input.WorkerInstanceID)
		if err != nil {
			return err
		}
		pending = pendingItems
		return nil
	}); err != nil {
		return result, fmt.Errorf("load inventory worker %s: %w", input.WorkerInstanceID, err)
	}

	now := s.clock.Now().UTC()
	var failures []error
	for _, record := range pending {
		if record.DispatchedAt.After(input.ReportedAt) {
			continue
		}
		entry, reported := inventory[record.ID]
		if !reported {
			continue
		}
		delete(inventory, record.ID)
		requestID := "inventory-" + record.ID
		exists, err := s.recoveryExists(ctx, requestID)
		if err != nil {
			result.Failed++
			failures = append(failures, fmt.Errorf("check recovery for pending assignment %s: %w", record.ID, err))
			continue
		}
		if exists {
			result.Existing++
			continue
		}
		mismatched := entry.TaskID != record.TaskID || entry.ExecutionID != record.ExecutionID || entry.FencingToken != record.FencingToken
		if !mismatched && !terminalInventoryState(entry.State) {
			applied := false
			if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
				current, err := store.Assignments().Get(ctx, record.ID)
				if err != nil {
					return err
				}
				if current.Status != assignment.StatusPending || !current.Active() {
					return nil
				}
				expected := current.Revision
				if err := current.Accept(now); err != nil {
					return err
				}
				if err := store.Assignments().Update(ctx, current, expected); err != nil {
					return err
				}
				applied = true
				return nil
			}); err != nil {
				result.Failed++
				failures = append(failures, fmt.Errorf("reconcile pending assignment %s: %w", record.ID, err))
				continue
			}
			if applied {
				result.Assignments++
				result.Acknowledged++
			}
			continue
		}
		result.Assignments++
		reason := "OTHER"
		message := "worker inventory reports a pending assignment with mismatched generation"
		if !mismatched {
			message = "worker inventory reports a terminal execution for a pending assignment"
			result.Terminal++
		} else {
			result.Mismatched++
		}
		recoveryResult, err := s.HandleRecoveryRequest(ctx, RecoveryRequestInput{
			RequestID: requestID, ExecutionID: record.ExecutionID, TaskID: record.TaskID,
			NodeExecutionID: record.NodeExecutionID, AssignmentID: record.ID,
			WorkerInstanceID: input.WorkerInstanceID, Reason: reason, Message: message,
			ObservedAt: &input.ReportedAt, RequestedAt: now, ForceManual: true,
		})
		if err != nil {
			result.Failed++
			failures = append(failures, fmt.Errorf("reconcile pending assignment %s: %w", record.ID, err))
			continue
		}
		applyInventoryDecision(&result, recoveryResult.Decision)
	}

	for _, record := range assignments {
		if record.DispatchedAt.After(input.ReportedAt) {
			continue
		}
		result.Assignments++
		requestID := "inventory-" + record.ID
		exists, err := s.recoveryExists(ctx, requestID)
		if err != nil {
			result.Failed++
			failures = append(failures, fmt.Errorf("check recovery for assignment %s: %w", record.ID, err))
			continue
		}
		if exists {
			result.Existing++
			delete(inventory, record.ID)
			continue
		}

		entry, reported := inventory[record.ID]
		delete(inventory, record.ID)
		checkpointCompatible := true
		if reported && entry.CheckpointID != "" {
			compatible, err := s.inventoryCheckpointCompatible(ctx, record, entry.CheckpointID)
			if err != nil {
				result.Failed++
				failures = append(failures, fmt.Errorf("check inventory checkpoint for assignment %s: %w", record.ID, err))
				continue
			}
			checkpointCompatible = compatible
		}
		reason := "OTHER"
		message := "assignment missing from worker inventory"
		forceManual := false
		switch {
		case reported && (entry.TaskID != record.TaskID || entry.ExecutionID != record.ExecutionID || entry.FencingToken != record.FencingToken):
			result.Mismatched++
			reason = "OTHER"
			message = "worker inventory reports a mismatched execution generation"
			forceManual = true
		case reported && !checkpointCompatible:
			result.Mismatched++
			reason = "OTHER"
			message = "worker inventory reports an incompatible checkpoint reference"
			forceManual = true
		case reported && terminalInventoryState(entry.State):
			result.Terminal++
			reason = "OTHER"
			message = "worker inventory reports a terminal execution without control-plane result"
			forceManual = true
		case reported:
			continue
		default:
			result.Missing++
		}

		recoveryResult, err := s.HandleRecoveryRequest(ctx, RecoveryRequestInput{
			RequestID: requestID, ExecutionID: record.ExecutionID, TaskID: record.TaskID,
			NodeExecutionID: record.NodeExecutionID, AssignmentID: record.ID,
			WorkerInstanceID: input.WorkerInstanceID, Reason: reason, Message: message,
			ObservedAt: &input.ReportedAt, RequestedAt: now, ForceManual: forceManual,
		})
		if err != nil {
			result.Failed++
			failures = append(failures, fmt.Errorf("reconcile inventory assignment %s: %w", record.ID, err))
			continue
		}
		applyInventoryDecision(&result, recoveryResult.Decision)
	}
	result.Ignored = len(inventory)
	return result, errors.Join(failures...)
}

func applyInventoryDecision(result *InventoryResult, decision recovery.Decision) {
	switch decision {
	case recovery.DecisionRequeue:
		result.Requeued++
	case recovery.DecisionManual:
		result.Manual++
	case recovery.DecisionAbort:
		result.Aborted++
	case recovery.DecisionRetry, recovery.DecisionFail:
	}
}

func (s *Service) inventoryCheckpointCompatible(ctx context.Context, record *assignment.Assignment, checkpointID string) (bool, error) {
	compatible := false
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		point, err := store.Checkpoints().Get(ctx, checkpointID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		compatible = point.Status == recovery.CheckpointActive &&
			point.AssignmentID == record.ID &&
			point.ExecutionID == record.ExecutionID &&
			point.NodeExecutionID == record.NodeExecutionID &&
			point.FencingToken == record.FencingToken
		return nil
	}); err != nil {
		return false, err
	}
	return compatible, nil
}

func (s *Service) recoveryExists(ctx context.Context, requestID string) (bool, error) {
	exists := false
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		_, err := store.Recoveries().GetByRequestID(ctx, requestID)
		switch {
		case err == nil:
			exists = true
			return nil
		case errors.Is(err, ports.ErrNotFound):
			return nil
		default:
			return err
		}
	}); err != nil {
		return false, err
	}
	return exists, nil
}

func validInventoryState(state string) bool {
	switch state {
	case "RUNNING", "PAUSED", "WAITING", "SUCCEEDED", "FAILED", "CANCELLED":
		return true
	default:
		return false
	}
}

func terminalInventoryState(state string) bool {
	switch state {
	case "SUCCEEDED", "FAILED", "CANCELLED":
		return true
	default:
		return false
	}
}

// replaySafety 从 Worker 能力声明中提取该 Agent 的重放安全级别。
func (s *Service) replaySafety(ctx context.Context, store ports.Store, record *assignment.Assignment) (registry.ReplaySafety, error) {
	worker, err := store.Workers().Get(ctx, record.WorkerInstanceID)
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return registry.ReplayUnknown, nil
		}
		return registry.ReplayUnknown, err
	}
	return registry.EvaluateReplaySafety(worker.Advertisements, record.AgentID, record.AgentVersion), nil
}

// canAutoRequeue 判断失败执行是否仍可由控制面安全重排。
func canAutoRequeue(record *assignment.Assignment, node *execution.NodeExecution, run *execution.Run) bool {
	return run.State == execution.RunRunning &&
		node.State == execution.NodeRunning &&
		node.FencingToken == record.FencingToken &&
		node.Attempt < node.MaxAttempts &&
		record.Active()
}

// requeue 撤销旧授权、把节点退回 READY 并立即尝试新派发。
// 没有可用 Worker 时节点保持 READY，交由调度循环后续派发。
func (s *Service) requeue(ctx context.Context, store ports.Store, record *assignment.Assignment, node *execution.NodeExecution, now time.Time) (string, int64, error) {
	expected := record.Revision
	if err := record.Revoke(now); err != nil {
		return "", 0, err
	}
	if err := store.Assignments().Update(ctx, record, expected); err != nil {
		return "", 0, err
	}
	expectedNode := node.Revision
	if err := node.ScheduleRetry(now, 0); err != nil {
		return "", 0, err
	}
	if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
		return "", 0, err
	}
	assigned, created, err := s.dispatcher.DispatchNodeInStore(ctx, store, node.ID)
	if err != nil {
		return "", 0, err
	}
	if !created || assigned == nil {
		return "", 0, nil
	}
	return assigned.ID, assigned.FencingToken, nil
}

func (s *Service) findAssignment(ctx context.Context, store ports.Store, input RecoveryRequestInput) (*assignment.Assignment, error) {
	var (
		record *assignment.Assignment
		err    error
	)
	if input.AssignmentID != "" {
		record, err = store.Assignments().Get(ctx, input.AssignmentID)
	} else {
		record, err = store.Assignments().GetByExecutionID(ctx, input.ExecutionID)
	}
	if err != nil {
		if errors.Is(err, ports.ErrNotFound) {
			return nil, fmt.Errorf("%w: recovery request %s references unknown assignment", ports.ErrInvalidMessage, input.RequestID)
		}
		return nil, err
	}
	if record.ExecutionID != input.ExecutionID || record.NodeExecutionID != input.NodeExecutionID {
		return nil, fmt.Errorf("%w: recovery request %s does not match assignment", ports.ErrInvalidMessage, input.RequestID)
	}
	if input.WorkerInstanceID != "" && record.WorkerInstanceID != input.WorkerInstanceID {
		return nil, fmt.Errorf("%w: recovery request %s worker does not match assignment", ports.ErrInvalidMessage, input.RequestID)
	}
	if input.TaskID != "" && record.TaskID != input.TaskID {
		return nil, fmt.Errorf("%w: recovery request %s task does not match assignment", ports.ErrInvalidMessage, input.RequestID)
	}
	return record, nil
}

type recoveryDecisionDocument struct {
	DecisionID      string    `json:"decision_id"`
	RequestID       string    `json:"request_id"`
	ExecutionID     string    `json:"execution_id"`
	TaskID          string    `json:"task_id,omitempty"`
	NodeExecutionID string    `json:"node_execution_id"`
	Decision        string    `json:"decision"`
	Reason          string    `json:"reason,omitempty"`
	CheckpointID    string    `json:"checkpoint_id,omitempty"`
	NewAssignmentID string    `json:"new_assignment_id,omitempty"`
	NewFencingToken int64     `json:"new_fencing_token,omitempty"`
	DecidedAt       time.Time `json:"decided_at"`
}

func checkpointIncompatibility(
	checkpoint *recovery.Checkpoint,
	record *assignment.Assignment,
	node *execution.NodeExecution,
	run *execution.Run,
) string {
	switch {
	case checkpoint.Status != recovery.CheckpointActive:
		return "checkpoint is not active"
	case checkpoint.NodeExecutionID != node.ID:
		return "checkpoint belongs to a different node execution"
	case checkpoint.RunID != run.ID:
		return "checkpoint belongs to a different run"
	case checkpoint.TenantID != record.TenantID || checkpoint.WorkflowID != record.WorkflowID:
		return "checkpoint scope does not match assignment"
	case checkpoint.FencingToken > record.FencingToken:
		return "checkpoint fencing token is newer than current assignment"
	case checkpoint.Sequence <= 0 || checkpoint.StateVersion < 0:
		return "checkpoint version metadata is invalid"
	default:
		return ""
	}
}

// CheckpointReconciliationSummary 汇总检查点生命周期对账结果。
type CheckpointReconciliationSummary struct {
	Active  int
	Expired int
	Failed  int
}

// ReconcileCheckpoints 将终态运行的 ACTIVE 检查点标记为 EXPIRED，避免被后续恢复误用。
func (s *Service) ReconcileCheckpoints(ctx context.Context, limit int) (CheckpointReconciliationSummary, error) {
	summary := CheckpointReconciliationSummary{}
	if limit <= 0 {
		limit = 100
	}
	now := s.clock.Now().UTC()
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Checkpoints().ListActive(ctx, limit)
		if err != nil {
			return err
		}
		for _, item := range items {
			node, err := store.Nodes().Get(ctx, item.NodeExecutionID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					if expireErr := store.Checkpoints().Expire(ctx, item.ID, now); expireErr != nil {
						return expireErr
					}
					summary.Expired++
					continue
				}
				return err
			}
			terminal := node.State.Terminal()
			if !terminal {
				run, err := store.Runs().GetByID(ctx, node.RunID)
				if err != nil {
					return err
				}
				terminal = run.State.Terminal()
			}
			if terminal {
				if err := store.Checkpoints().Expire(ctx, item.ID, now); err != nil {
					return err
				}
				summary.Expired++
				continue
			}
			summary.Active++
		}
		return nil
	})
	if err != nil {
		return CheckpointReconciliationSummary{}, fmt.Errorf("reconcile checkpoints: %w", err)
	}
	return summary, nil
}

func (s *Service) appendRecoveryDecision(ctx context.Context, store ports.Store, item *recovery.Record, now time.Time) error {
	document := recoveryDecisionDocument{
		DecisionID: item.DecisionID, RequestID: item.RequestID, ExecutionID: item.ExecutionID,
		NodeExecutionID: item.NodeExecutionID,
		Decision:        string(item.Decision), Reason: item.Message, CheckpointID: item.CheckpointID,
		NewAssignmentID: item.NewAssignmentID, NewFencingToken: item.NewFencingToken,
		DecidedAt: now,
	}
	payload, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("encode recovery decision: %w", err)
	}
	messageID, err := s.ids.New()
	if err != nil {
		return fmt.Errorf("generate recovery decision message id: %w", err)
	}
	return store.Outbox().Append(ctx, ports.OutboxMessage{
		ID:          messageID,
		Type:        protocol.TypeRecoveryDecided,
		Topic:       protocol.TopicExecutionRecoveryDecisionPrefix + item.WorkerInstanceID,
		SubjectType: subjectRecovery,
		SubjectID:   item.ID,
		OccurredAt:  now,
		Payload:     payload,
	})
}

func (s *Service) appendAcknowledgement(
	ctx context.Context,
	store ports.Store,
	record *assignment.Assignment,
	input CheckpointInput,
	result CheckpointResult,
	category string,
	severity string,
	now time.Time,
) error {
	document := acknowledgementDocument{
		ReportID:       input.ReportID,
		CheckpointID:   input.CheckpointID,
		ExecutionID:    input.ExecutionID,
		AssignmentID:   input.AssignmentID,
		FencingToken:   input.FencingToken,
		Status:         result.Status,
		AcknowledgedAt: now,
	}
	if result.Status == checkpointStatusRejected {
		document.Error = &acknowledgementError{
			Code:       result.ErrorCode,
			Category:   category,
			Message:    result.Message,
			OccurredAt: now,
			Classification: acknowledgementClassification{
				Category:  category,
				Severity:  severity,
				Retryable: false,
			},
		}
	}
	payload, err := json.Marshal(document)
	if err != nil {
		return fmt.Errorf("encode checkpoint acknowledgement: %w", err)
	}
	ackID, err := s.ids.New()
	if err != nil {
		return fmt.Errorf("generate checkpoint acknowledgement id: %w", err)
	}
	return store.Outbox().Append(ctx, ports.OutboxMessage{
		ID:          ackID,
		Type:        protocol.TypeCheckpointAck,
		Topic:       protocol.TopicExecutionCheckpointAckPrefix + record.WorkerInstanceID,
		SubjectType: subjectCheckpoint,
		SubjectID:   input.CheckpointID,
		OccurredAt:  now,
		Payload:     payload,
	})
}
