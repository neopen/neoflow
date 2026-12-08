// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package inventorymsg

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubService struct {
	input  recoveryapp.InventoryInput
	result recoveryapp.InventoryResult
	err    error
}

func (s *stubService) ReconcileInventory(_ context.Context, input recoveryapp.InventoryInput) (recoveryapp.InventoryResult, error) {
	s.input = input
	return s.result, s.err
}

type stubValidator struct {
	schema string
}

func (v *stubValidator) Validate(schemaID string, _ any) error {
	v.schema = schemaID
	return nil
}

func TestHandlerDispatchesInventory(t *testing.T) {
	service := &stubService{result: recoveryapp.InventoryResult{Assignments: 2, Requeued: 1, Manual: 1}}
	validator := &stubValidator{}
	handler, err := NewHandler(service, validator, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	payload, _ := json.Marshal(map[string]any{
		"inventory_id":        "inventory-1",
		"worker_instance_id":  "worker-instance-1",
		"neotask_instance_id": "neotask-1",
		"reported_at":         "2026-12-08T12:00:00Z",
		"executions": []map[string]any{{
			"task_id": "task-1", "execution_id": "execution-1",
			"assignment_id": "assignment-1", "fencing_token": 7,
			"state": "RUNNING", "checkpoint_id": "checkpoint-1",
			"updated_at": "2026-12-08T11:59:30Z",
		}},
	})
	envelope := ports.Envelope{
		MessageID: "message-1", Type: protocol.TypeExecutionInventory, Payload: payload,
	}
	if err := handler.Handle(context.Background(), envelope); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if validator.schema != protocol.SchemaExecutionInventory {
		t.Fatalf("schema = %q", validator.schema)
	}
	if service.input.InventoryID != "inventory-1" ||
		service.input.WorkerInstanceID != "worker-instance-1" ||
		service.input.NeoTaskInstanceID != "neotask-1" ||
		!service.input.ReportedAt.Equal(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("input = %+v", service.input)
	}
	if len(service.input.Executions) != 1 {
		t.Fatalf("executions = %+v", service.input.Executions)
	}
	entry := service.input.Executions[0]
	if entry.AssignmentID != "assignment-1" || entry.FencingToken != 7 ||
		entry.State != "RUNNING" || entry.CheckpointID != "checkpoint-1" ||
		entry.UpdatedAt == nil || !entry.UpdatedAt.Equal(time.Date(2026, 12, 8, 11, 59, 30, 0, time.UTC)) {
		t.Fatalf("entry = %+v", entry)
	}

	if err := handler.Handle(context.Background(), ports.Envelope{
		MessageID: "message-2", Type: "unexpected", Payload: payload,
	}); err == nil {
		t.Fatal("expected error for unexpected type")
	}
}
