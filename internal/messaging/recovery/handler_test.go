// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package recoverymsg

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubService struct {
	input  recoveryapp.RecoveryRequestInput
	result recoveryapp.RecoveryResult
}

func (s *stubService) HandleRecoveryRequest(_ context.Context, input recoveryapp.RecoveryRequestInput) (recoveryapp.RecoveryResult, error) {
	s.input = input
	return s.result, nil
}

type stubValidator struct {
	schema string
}

func (v *stubValidator) Validate(schemaID string, _ any) error {
	v.schema = schemaID
	return nil
}

func TestHandlerDispatchesRecoveryRequest(t *testing.T) {
	service := &stubService{result: recoveryapp.RecoveryResult{
		Applied: true, Decision: recovery.DecisionManual, Status: recovery.RecordInProgress,
	}}
	validator := &stubValidator{}
	handler, err := NewHandler(service, validator, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	payload, _ := json.Marshal(map[string]any{
		"request_id":         "request-1",
		"execution_id":       "exec-1",
		"node_execution_id":  "node-exec-1",
		"assignment_id":      "assignment-1",
		"worker_instance_id": "worker-instance-1",
		"reason":             "LEASE_EXPIRED",
		"message":            "lease expired",
		"requested_at":       "2026-12-06T11:00:00Z",
	})
	envelope := ports.Envelope{
		MessageID: "message-1", Type: protocol.TypeRecoveryRequested, Payload: payload,
	}
	if err := handler.Handle(context.Background(), envelope); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if validator.schema != protocol.SchemaRecoveryRequest {
		t.Fatalf("schema = %q", validator.schema)
	}
	if service.input.RequestID != "request-1" || service.input.ExecutionID != "exec-1" ||
		service.input.NodeExecutionID != "node-exec-1" || service.input.Reason != "LEASE_EXPIRED" {
		t.Fatalf("input = %+v", service.input)
	}

	if err := handler.Handle(context.Background(), ports.Envelope{
		MessageID: "message-2", Type: "unexpected", Payload: payload,
	}); err == nil {
		t.Fatal("expected error for unexpected type")
	}
}
