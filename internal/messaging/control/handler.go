// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package controlmsg 将控制确认/结果消息映射为应用用例。
package controlmsg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	controlapp "github.com/neopen/neoflow/internal/application/control"
	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/protocol"
)

// Validator 校验 Shared Contracts 实例。
type Validator interface {
	Validate(schemaID string, instance any) error
}

// Service 是控制结果用例的抽象。
type Service interface {
	HandleAcknowledgement(ctx context.Context, input controlapp.AcknowledgementInput) (bool, error)
	HandleResult(ctx context.Context, input controlapp.ResultInput) (bool, error)
}

// Handler 处理控制确认与最终结果。
type Handler struct {
	service   Service
	validator Validator
	logger    *slog.Logger
}

// NewHandler 构造控制消息处理器。
func NewHandler(service Service, validator Validator, logger *slog.Logger) (*Handler, error) {
	if service == nil || validator == nil || logger == nil {
		return nil, errors.New("control message handler: dependencies must not be nil")
	}
	return &Handler{service: service, validator: validator, logger: logger}, nil
}

type acknowledgementMessage struct {
	AcknowledgementID     string    `json:"acknowledgement_id"`
	ControlID             string    `json:"control_id"`
	SubjectType           string    `json:"subject_type"`
	SubjectID             string    `json:"subject_id"`
	AcknowledgementStatus string    `json:"acknowledgement_status"`
	RejectionCode         string    `json:"rejection_code"`
	RejectionMessage      string    `json:"rejection_message"`
	AcknowledgedAt        time.Time `json:"acknowledged_at"`
}

type resultMessage struct {
	ControlID     string    `json:"control_id"`
	SubjectType   string    `json:"subject_type"`
	SubjectID     string    `json:"subject_id"`
	ResultStatus  string    `json:"result_status"`
	ResultMessage string    `json:"result_message"`
	CompletedAt   time.Time `json:"completed_at"`
}

// Handle 处理 control.acknowledgement / control.result。
func (h *Handler) Handle(ctx context.Context, envelope ports.Envelope) error {
	switch envelope.Type {
	case protocol.TypeControlAck:
		return h.handleAcknowledgement(ctx, envelope)
	case protocol.TypeControlResult:
		return h.handleResult(ctx, envelope)
	default:
		return fmt.Errorf("%w: unexpected control type %q", ports.ErrInvalidMessage, envelope.Type)
	}
}

func (h *Handler) handleAcknowledgement(ctx context.Context, envelope ports.Envelope) error {
	if err := validateDocument(envelope.Payload, protocol.SchemaControlAck, h.validator); err != nil {
		return err
	}
	var message acknowledgementMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode control acknowledgement: %w", ports.ErrInvalidMessage, err)
	}
	applied, err := h.service.HandleAcknowledgement(ctx, controlapp.AcknowledgementInput{
		ControlID:     message.ControlID,
		SubjectID:     message.SubjectID,
		Status:        message.AcknowledgementStatus,
		RejectionCode: message.RejectionCode,
		Message:       message.RejectionMessage,
	})
	if err != nil {
		return err
	}
	h.logger.Info("control acknowledgement handled",
		"control_id", message.ControlID,
		"status", message.AcknowledgementStatus,
		"rejection_code", message.RejectionCode,
		"applied", applied)
	return nil
}

func (h *Handler) handleResult(ctx context.Context, envelope ports.Envelope) error {
	if err := validateDocument(envelope.Payload, protocol.SchemaControlResult, h.validator); err != nil {
		return err
	}
	var message resultMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode control result: %w", ports.ErrInvalidMessage, err)
	}
	applied, err := h.service.HandleResult(ctx, controlapp.ResultInput{
		ControlID: message.ControlID,
		SubjectID: message.SubjectID,
		Status:    message.ResultStatus,
		Message:   message.ResultMessage,
	})
	if err != nil {
		return err
	}
	h.logger.Info("control result handled",
		"control_id", message.ControlID,
		"status", message.ResultStatus,
		"applied", applied)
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
