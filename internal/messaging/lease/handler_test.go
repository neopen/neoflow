// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package leasemsg

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	executionapp "github.com/neopen/neoflow/internal/application/execution"
	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubService struct {
	input  executionapp.RenewalInput
	result executionapp.RenewalResult
}

func (s *stubService) HandleLeaseRenewal(_ context.Context, input executionapp.RenewalInput) (executionapp.RenewalResult, error) {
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

func TestHandlerDispatchesLeaseRenewal(t *testing.T) {
	service := &stubService{result: executionapp.RenewalResult{
		Applied: true, Status: assignment.RenewalAccepted, Response: json.RawMessage(`{}`),
	}}
	validator := &stubValidator{}
	handler, err := NewHandler(service, validator, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	payload, _ := json.Marshal(map[string]any{
		"renewal_id":           "renewal-1",
		"lease_id":             "lease-1",
		"assignment_id":        "assignment-1",
		"fencing_token":        7,
		"worker_instance_id":   "worker-instance-1",
		"neotask_instance_id":  "neotask-1",
		"requested_at":         "2026-12-07T10:00:00Z",
		"requested_expires_at": "2026-12-07T10:05:00Z",
	})
	envelope := ports.Envelope{
		MessageID: "message-1", Type: protocol.TypeLeaseRenewal, Payload: payload,
	}
	if err := handler.Handle(context.Background(), envelope); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if validator.schema != protocol.SchemaLeaseRenewal {
		t.Fatalf("schema = %q", validator.schema)
	}
	if service.input.RenewalID != "renewal-1" || service.input.LeaseID != "lease-1" ||
		service.input.FencingToken != 7 || service.input.WorkerInstanceID != "worker-instance-1" {
		t.Fatalf("input = %+v", service.input)
	}

	if err := handler.Handle(context.Background(), ports.Envelope{
		MessageID: "message-2", Type: "unexpected", Payload: payload,
	}); err == nil {
		t.Fatal("expected error for unexpected type")
	}
}
