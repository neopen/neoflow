// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package checkpointmsg 将检查点上报映射为恢复用例。
package checkpointmsg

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

// Service 是检查点上报用例的抽象。
type Service interface {
	HandleCheckpoint(ctx context.Context, input recoveryapp.CheckpointInput) (recoveryapp.CheckpointResult, error)
}

// Handler 处理 execution.checkpoint.persisted。
type Handler struct {
	service   Service
	validator Validator
	logger    *slog.Logger
}

// NewHandler 构造检查点消息处理器。
func NewHandler(service Service, validator Validator, logger *slog.Logger) (*Handler, error) {
	if service == nil || validator == nil || logger == nil {
		return nil, errors.New("checkpoint message handler: dependencies must not be nil")
	}
	return &Handler{service: service, validator: validator, logger: logger}, nil
}

type checkpointMessage struct {
	CheckpointID string          `json:"checkpoint_id"`
	ExecutionID  string          `json:"execution_id"`
	AssignmentID string          `json:"assignment_id"`
	FencingToken int64           `json:"fencing_token"`
	Sequence     int64           `json:"sequence"`
	StateVersion int64           `json:"state_version"`
	Resource     json.RawMessage `json:"resource"`
	CreatedAt    time.Time       `json:"created_at"`
}

// Handle 处理检查点上报并使用传输消息 ID 作为 report_id。
func (h *Handler) Handle(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeCheckpointReported {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if err := validateDocument(envelope.Payload, protocol.SchemaCheckpoint, h.validator); err != nil {
		return err
	}
	var message checkpointMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode checkpoint: %w", ports.ErrInvalidMessage, err)
	}
	result, err := h.service.HandleCheckpoint(ctx, recoveryapp.CheckpointInput{
		ReportID:     envelope.MessageID,
		CheckpointID: message.CheckpointID,
		ExecutionID:  message.ExecutionID,
		AssignmentID: message.AssignmentID,
		FencingToken: message.FencingToken,
		Sequence:     message.Sequence,
		StateVersion: message.StateVersion,
		Resource:     message.Resource,
		CreatedAt:    message.CreatedAt,
	})
	if err != nil {
		return err
	}
	h.logger.Info("checkpoint report handled",
		"report_id", envelope.MessageID,
		"checkpoint_id", message.CheckpointID,
		"execution_id", message.ExecutionID,
		"sequence", message.Sequence,
		"status", result.Status,
		"error_code", result.ErrorCode,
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
