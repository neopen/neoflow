// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package recoveryapp 校验检查点上报并生成控制面确认。
package recoveryapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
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

// Service 消费检查点引用并把确认写入 Outbox。
type Service struct {
	tx    ports.Transactor
	ids   ports.IDGenerator
	clock ports.Clock
}

// NewService 构造检查点服务。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock) (*Service, error) {
	if tx == nil || ids == nil || clock == nil {
		return nil, errors.New("recovery service: dependencies must not be nil")
	}
	return &Service{tx: tx, ids: ids, clock: clock}, nil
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
}

// RecoveryResult 是恢复请求的处理结论。
type RecoveryResult struct {
	Applied    bool
	Decision   recovery.Decision
	Status     recovery.RecordStatus
	RecoveryID string
	DecisionID string
}

// HandleRecoveryRequest 记录恢复请求并按安全默认值作出决策。
// 在 ReplaySafety 落地前，非终态执行一律转人工；已终态执行直接中止恢复。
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

		decision := recovery.DecisionManual
		status := recovery.RecordInProgress
		if run.State.Terminal() || node.State.Terminal() {
			decision = recovery.DecisionAbort
			status = recovery.RecordAborted
		}

		checkpointID := input.CheckpointID
		if checkpointID == "" {
			checkpoint, err := store.Checkpoints().LatestByExecution(ctx, record.ExecutionID)
			if err != nil && !errors.Is(err, ports.ErrNotFound) {
				return err
			}
			if checkpoint != nil {
				checkpointID = checkpoint.ID
			}
		}

		decidedAt := now
		var completedAt *time.Time
		if status == recovery.RecordAborted {
			completedAt = &now
		}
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
			Reason: input.Reason, Message: input.Message, CheckpointID: checkpointID,
			Decision: decision, Status: status, PreviousFencingToken: record.FencingToken,
			CreatedAt: now, DecidedAt: &decidedAt, CompletedAt: completedAt,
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
			RecoveryID: item.ID, DecisionID: item.DecisionID,
		}
		return nil
	})
	if err != nil {
		return RecoveryResult{}, fmt.Errorf("handle recovery request: %w", err)
	}
	return result, nil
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
	DecidedAt       time.Time `json:"decided_at"`
}

func (s *Service) appendRecoveryDecision(ctx context.Context, store ports.Store, item *recovery.Record, now time.Time) error {
	document := recoveryDecisionDocument{
		DecisionID: item.DecisionID, RequestID: item.RequestID, ExecutionID: item.ExecutionID,
		NodeExecutionID: item.NodeExecutionID,
		Decision:        string(item.Decision), Reason: item.Message, CheckpointID: item.CheckpointID,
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
