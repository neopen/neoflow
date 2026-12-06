// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package controlmsg

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	controlapp "github.com/neopen/neoflow/internal/application/control"
	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubService struct {
	ack    controlapp.AcknowledgementInput
	result controlapp.ResultInput
}

func (s *stubService) HandleAcknowledgement(_ context.Context, input controlapp.AcknowledgementInput) (bool, error) {
	s.ack = input
	return true, nil
}

func (s *stubService) HandleResult(_ context.Context, input controlapp.ResultInput) (bool, error) {
	s.result = input
	return true, nil
}

type stubValidator struct{}

func (stubValidator) Validate(string, any) error { return nil }

func TestHandlerDispatchesControlMessages(t *testing.T) {
	service := &stubService{}
	handler, err := NewHandler(service, stubValidator{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	ctx := context.Background()

	ackPayload, _ := json.Marshal(map[string]any{
		"acknowledgement_id": "ack-1", "control_id": "control-1",
		"subject_type": "EXECUTION", "subject_id": "exec-1",
		"acknowledgement_status": "ACCEPTED", "acknowledged_at": "2026-12-06T00:00:00Z",
	})
	if err := handler.Handle(ctx, ports.Envelope{Type: protocol.TypeControlAck, Payload: ackPayload}); err != nil {
		t.Fatalf("Handle(ack) error = %v", err)
	}
	if service.ack.ControlID != "control-1" || service.ack.Status != "ACCEPTED" {
		t.Fatalf("ack = %+v", service.ack)
	}

	resultPayload, _ := json.Marshal(map[string]any{
		"control_id": "control-1", "subject_type": "EXECUTION", "subject_id": "exec-1",
		"result_status": "COMPLETED", "completed_at": "2026-12-06T00:00:01Z",
	})
	if err := handler.Handle(ctx, ports.Envelope{Type: protocol.TypeControlResult, Payload: resultPayload}); err != nil {
		t.Fatalf("Handle(result) error = %v", err)
	}
	if service.result.ControlID != "control-1" || service.result.Status != "COMPLETED" {
		t.Fatalf("result = %+v", service.result)
	}

	if err := handler.Handle(ctx, ports.Envelope{Type: "unexpected", Payload: []byte(`{}`)}); err == nil {
		t.Fatal("expected error for unexpected control type")
	}
}
