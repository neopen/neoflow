// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package leasemsg 将租约续期请求映射为执行用例。
package leasemsg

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

// Service 是租约续期用例的抽象。
type Service interface {
	HandleLeaseRenewal(ctx context.Context, input executionapp.RenewalInput) (executionapp.RenewalResult, error)
}

// Handler 处理 execution.lease.renewal。
type Handler struct {
	service   Service
	validator Validator
	logger    *slog.Logger
}

// NewHandler 构造租约续期消息处理器。
func NewHandler(service Service, validator Validator, logger *slog.Logger) (*Handler, error) {
	if service == nil || validator == nil || logger == nil {
		return nil, errors.New("lease message handler: dependencies must not be nil")
	}
	return &Handler{service: service, validator: validator, logger: logger}, nil
}

type leaseRenewalMessage struct {
	RenewalID          string    `json:"renewal_id"`
	LeaseID            string    `json:"lease_id"`
	AssignmentID       string    `json:"assignment_id"`
	FencingToken       int64     `json:"fencing_token"`
	WorkerInstanceID   string    `json:"worker_instance_id"`
	NeoTaskInstanceID  string    `json:"neotask_instance_id"`
	RequestedAt        time.Time `json:"requested_at"`
	RequestedExpiresAt time.Time `json:"requested_expires_at"`
}

// Handle 处理租约续期请求；响应通过 execution.lease.renew 定向投递。
func (h *Handler) Handle(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeLeaseRenewal {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if err := validateDocument(envelope.Payload, protocol.SchemaLeaseRenewal, h.validator); err != nil {
		return err
	}
	var message leaseRenewalMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode lease renewal: %w", ports.ErrInvalidMessage, err)
	}
	result, err := h.service.HandleLeaseRenewal(ctx, executionapp.RenewalInput{
		RenewalID: message.RenewalID, LeaseID: message.LeaseID, AssignmentID: message.AssignmentID,
		FencingToken: message.FencingToken, WorkerInstanceID: message.WorkerInstanceID,
		NeoTaskInstanceID: message.NeoTaskInstanceID, RequestedAt: message.RequestedAt,
		RequestedExpiresAt: message.RequestedExpiresAt,
	})
	if err != nil {
		return err
	}
	h.logger.Info("lease renewal handled",
		"renewal_id", message.RenewalID,
		"assignment_id", message.AssignmentID,
		"status", result.Status,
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
