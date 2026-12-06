// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package recoverymsg 将恢复请求映射为恢复用例。
package recoverymsg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	"github.com/neopen/neoflow/internal/protocol"
)

// Validator 校验 Shared Contracts 实例。
type Validator interface {
	Validate(schemaID string, instance any) error
}

// Service 是恢复请求用例的抽象。
type Service interface {
	HandleRecoveryRequest(ctx context.Context, input recoveryapp.RecoveryRequestInput) (recoveryapp.RecoveryResult, error)
}

// Handler 处理 execution.recovery.requested。
type Handler struct {
	service   Service
	validator Validator
	logger    *slog.Logger
}

// NewHandler 构造恢复消息处理器。
func NewHandler(service Service, validator Validator, logger *slog.Logger) (*Handler, error) {
	if service == nil || validator == nil || logger == nil {
		return nil, errors.New("recovery message handler: dependencies must not be nil")
	}
	return &Handler{service: service, validator: validator, logger: logger}, nil
}

type recoveryRequestMessage struct {
	RequestID        string     `json:"request_id"`
	ExecutionID      string     `json:"execution_id"`
	TaskID           string     `json:"task_id"`
	NodeExecutionID  string     `json:"node_execution_id"`
	AssignmentID     string     `json:"assignment_id"`
	WorkerInstanceID string     `json:"worker_instance_id"`
	Reason           string     `json:"reason"`
	Message          string     `json:"message"`
	CheckpointID     string     `json:"checkpoint_id"`
	ObservedAt       *time.Time `json:"observed_at"`
	RequestedAt      time.Time  `json:"requested_at"`
}

// Handle 处理恢复请求；恢复请求无同步确认，决策通过独立消息下发。
func (h *Handler) Handle(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeRecoveryRequested {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if err := validateDocument(envelope.Payload, protocol.SchemaRecoveryRequest, h.validator); err != nil {
		return err
	}
	var message recoveryRequestMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode recovery request: %w", ports.ErrInvalidMessage, err)
	}
	result, err := h.service.HandleRecoveryRequest(ctx, recoveryapp.RecoveryRequestInput{
		RequestID: message.RequestID, ExecutionID: message.ExecutionID, TaskID: message.TaskID,
		NodeExecutionID: message.NodeExecutionID, AssignmentID: message.AssignmentID,
		WorkerInstanceID: message.WorkerInstanceID, Reason: message.Reason, Message: message.Message,
		CheckpointID: message.CheckpointID, ObservedAt: message.ObservedAt, RequestedAt: message.RequestedAt,
	})
	if err != nil {
		return err
	}
	h.logger.Info("recovery request handled",
		"request_id", message.RequestID,
		"execution_id", message.ExecutionID,
		"reason", message.Reason,
		"decision", result.Decision,
		"status", result.Status,
		"decision_id", result.DecisionID,
		"applied", result.Applied)
	return nil
}

func validateDocument(payload json.RawMessage, schemaID string, validator Validator) error {
	var document any
	if err := json.Unmarshal(payload, &document); err != nil {
		return fmt.Errorf("%w: decode payload: %w", ports.ErrInvalidMessage, err)
	}
	if err := validator.Validate(schemaID, document); err != nil {
		return fmt.Errorf("%w: %w", ports.ErrInvalidMessage, err)
	}
	return nil
}
