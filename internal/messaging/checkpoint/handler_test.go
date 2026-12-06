// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package checkpointmsg

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubService struct {
	input  recoveryapp.CheckpointInput
	result recoveryapp.CheckpointResult
	err    error
}

func (s *stubService) HandleCheckpoint(_ context.Context, input recoveryapp.CheckpointInput) (recoveryapp.CheckpointResult, error) {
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

func TestHandlerDispatchesCheckpoint(t *testing.T) {
	service := &stubService{result: recoveryapp.CheckpointResult{Applied: true, Status: "ACCEPTED"}}
	validator := &stubValidator{}
	handler, err := NewHandler(service, validator, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	payload, _ := json.Marshal(map[string]any{
		"checkpoint_id": "checkpoint-1",
		"execution_id":  "exec-1",
		"assignment_id": "assignment-1",
		"fencing_token": 7,
		"sequence":      1,
		"state_version": 3,
		"resource": map[string]any{
			"resource_id": "resource-1", "resource_type": "OTHER",
		},
		"created_at": "2026-12-06T10:00:00Z",
	})
	envelope := ports.Envelope{
		MessageID: "report-1", Type: protocol.TypeCheckpointReported, Payload: payload,
	}
	if err := handler.Handle(context.Background(), envelope); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if validator.schema != protocol.SchemaCheckpoint {
		t.Fatalf("schema = %q", validator.schema)
	}
	if service.input.ReportID != "report-1" || service.input.CheckpointID != "checkpoint-1" ||
		service.input.ExecutionID != "exec-1" || service.input.FencingToken != 7 ||
		service.input.Sequence != 1 || service.input.StateVersion != 3 {
		t.Fatalf("input = %+v", service.input)
	}

	if err := handler.Handle(context.Background(), ports.Envelope{
		MessageID: "report-2", Type: "unexpected", Payload: payload,
	}); err == nil {
		t.Fatal("expected error for unexpected type")
	}
}
