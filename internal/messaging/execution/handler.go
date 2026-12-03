// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package executionmsg 将执行面消息映射为应用用例。
package executionmsg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	executionapp "github.com/neopen/neoflow/internal/application/execution"
	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/protocol"
)

// Validator 校验 Shared Contracts 实例。
type Validator interface {
	Validate(schemaID string, instance any) error
}

// Service 是执行结果用例的抽象。
type Service interface {
	HandleAcknowledgement(ctx context.Context, input executionapp.AcknowledgementInput) (bool, error)
	HandleResult(ctx context.Context, input executionapp.ResultInput) (bool, error)
}

// Handler 处理授权确认与执行结果消息。
type Handler struct {
	service   Service
	validator Validator
	logger    *slog.Logger
}

// NewHandler 构造消息处理器。
func NewHandler(service Service, validator Validator, logger *slog.Logger) (*Handler, error) {
	if service == nil || validator == nil || logger == nil {
		return nil, errors.New("execution message handler: dependencies must not be nil")
	}
	return &Handler{service: service, validator: validator, logger: logger}, nil
}

type acknowledgementMessage struct {
	AssignmentID     string    `json:"assignment_id"`
	WorkerInstanceID string    `json:"worker_instance_id"`
	Status           string    `json:"status"`
	FencingToken     int64     `json:"fencing_token"`
	AcknowledgedAt   time.Time `json:"acknowledged_at"`
}

type resultMessage struct {
	ExecutionID  string    `json:"execution_id"`
	TaskID       string    `json:"task_id"`
	ResultStatus string    `json:"result_status"`
	ReportedAt   time.Time `json:"reported_at"`
}

// HandleAcknowledgement 处理 execution.assignment.accepted/rejected。
func (h *Handler) HandleAcknowledgement(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeAssignmentAccepted && envelope.Type != protocol.TypeAssignmentRejected {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if _, err := decodeDocument(envelope.Payload, protocol.SchemaAssignmentAck, h.validator); err != nil {
		return err
	}
	var message acknowledgementMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode assignment acknowledgement: %w", ports.ErrInvalidMessage, err)
	}
	if envelope.Type == protocol.TypeAssignmentAccepted && message.Status != "ACCEPTED" ||
		envelope.Type == protocol.TypeAssignmentRejected && message.Status != "REJECTED" {
		return fmt.Errorf("%w: message type and status disagree", ports.ErrInvalidMessage)
	}
	applied, err := h.service.HandleAcknowledgement(ctx, executionapp.AcknowledgementInput{
		AssignmentID:     message.AssignmentID,
		WorkerInstanceID: message.WorkerInstanceID,
		Status:           message.Status,
		FencingToken:     message.FencingToken,
		AcknowledgedAt:   message.AcknowledgedAt,
	})
	if err != nil {
		return err
	}
	h.logger.Info("assignment acknowledgement handled",
		"assignment_id", message.AssignmentID,
		"status", message.Status,
		"applied", applied)
	return nil
}

// HandleResult 处理 execution.succeeded/failed。
func (h *Handler) HandleResult(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeExecutionSucceeded && envelope.Type != protocol.TypeExecutionFailed {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if _, err := decodeDocument(envelope.Payload, protocol.SchemaExecutionResult, h.validator); err != nil {
		return err
	}
	var message resultMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode execution result: %w", ports.ErrInvalidMessage, err)
	}
	expected := "SUCCEEDED"
	if envelope.Type == protocol.TypeExecutionFailed {
		expected = "FAILED"
	}
	if message.ResultStatus != expected {
		return fmt.Errorf("%w: message type and result_status disagree", ports.ErrInvalidMessage)
	}
	applied, err := h.service.HandleResult(ctx, executionapp.ResultInput{
		ExecutionID:  message.ExecutionID,
		TaskID:       message.TaskID,
		ResultStatus: message.ResultStatus,
		ReportedAt:   message.ReportedAt,
	})
	if err != nil {
		return err
	}
	h.logger.Info("execution result handled",
		"execution_id", message.ExecutionID,
		"status", message.ResultStatus,
		"applied", applied)
	return nil
}

func decodeDocument(payload json.RawMessage, schemaID string, validator Validator) (any, error) {
	var document any
	if err := json.Unmarshal(payload, &document); err != nil {
		return nil, fmt.Errorf("%w: decode payload: %w", ports.ErrInvalidMessage, err)
	}
	if err := validator.Validate(schemaID, document); err != nil {
		return nil, fmt.Errorf("%w: %w", ports.ErrInvalidMessage, err)
	}
	return document, nil
}
