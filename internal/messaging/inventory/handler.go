// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package inventorymsg 将执行状态清单映射为恢复对账用例。
package inventorymsg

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

// Service 是执行状态清单对账用例的抽象。
type Service interface {
	ReconcileInventory(ctx context.Context, input recoveryapp.InventoryInput) (recoveryapp.InventoryResult, error)
}

// Handler 处理 execution.inventory.reported。
type Handler struct {
	service   Service
	validator Validator
	logger    *slog.Logger
}

// NewHandler 构造执行状态清单处理器。
func NewHandler(service Service, validator Validator, logger *slog.Logger) (*Handler, error) {
	if service == nil || validator == nil || logger == nil {
		return nil, errors.New("inventory message handler: dependencies must not be nil")
	}
	return &Handler{service: service, validator: validator, logger: logger}, nil
}

type inventoryMessage struct {
	InventoryID       string               `json:"inventory_id"`
	WorkerInstanceID  string               `json:"worker_instance_id"`
	NeoTaskInstanceID string               `json:"neotask_instance_id"`
	ReportedAt        time.Time            `json:"reported_at"`
	Executions        []inventoryExecution `json:"executions"`
}

type inventoryExecution struct {
	TaskID       string     `json:"task_id"`
	ExecutionID  string     `json:"execution_id"`
	AssignmentID string     `json:"assignment_id"`
	FencingToken int64      `json:"fencing_token"`
	State        string     `json:"state"`
	CheckpointID string     `json:"checkpoint_id"`
	Message      string     `json:"message"`
	UpdatedAt    *time.Time `json:"updated_at"`
}

// Handle 处理执行状态清单并返回对账统计。
func (h *Handler) Handle(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeExecutionInventory {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if err := validateDocument(envelope.Payload, protocol.SchemaExecutionInventory, h.validator); err != nil {
		return err
	}
	var message inventoryMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode execution inventory: %w", ports.ErrInvalidMessage, err)
	}
	input := recoveryapp.InventoryInput{
		InventoryID: message.InventoryID, WorkerInstanceID: message.WorkerInstanceID,
		NeoTaskInstanceID: message.NeoTaskInstanceID, ReportedAt: message.ReportedAt,
		Executions: make([]recoveryapp.InventoryExecution, 0, len(message.Executions)),
	}
	for _, item := range message.Executions {
		input.Executions = append(input.Executions, recoveryapp.InventoryExecution{
			TaskID: item.TaskID, ExecutionID: item.ExecutionID, AssignmentID: item.AssignmentID,
			FencingToken: item.FencingToken, State: item.State, CheckpointID: item.CheckpointID,
			Message: item.Message, UpdatedAt: item.UpdatedAt,
		})
	}
	result, err := h.service.ReconcileInventory(ctx, input)
	if err != nil {
		return err
	}
	h.logger.Info("execution inventory reconciled",
		"inventory_id", message.InventoryID,
		"worker_instance_id", message.WorkerInstanceID,
		"assignments", result.Assignments,
		"missing", result.Missing,
		"terminal", result.Terminal,
		"mismatched", result.Mismatched,
		"requeued", result.Requeued,
		"manual", result.Manual,
		"aborted", result.Aborted,
		"existing", result.Existing,
		"ignored", result.Ignored,
		"failed", result.Failed)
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
