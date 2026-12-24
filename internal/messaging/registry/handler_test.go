// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package registrymsg

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	registryapp "github.com/neopen/neoflow/internal/application/registry"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubService struct {
	registerInput  registryapp.RegisterInput
	registerResult *registry.WorkerInstance
	registerErr    error
	heartbeatInput registryapp.HeartbeatInput
	heartbeatErr   error
	heartbeatApply bool
}

func (s *stubService) Register(_ context.Context, input registryapp.RegisterInput) (*registry.WorkerInstance, bool, error) {
	s.registerInput = input
	if s.registerErr != nil {
		return nil, false, s.registerErr
	}
	if s.registerResult == nil {
		return &registry.WorkerInstance{WorkerInstanceID: input.WorkerInstanceID}, true, nil
	}
	return s.registerResult, true, nil
}

func (s *stubService) Heartbeat(_ context.Context, input registryapp.HeartbeatInput) (bool, error) {
	s.heartbeatInput = input
	return s.heartbeatApply, s.heartbeatErr
}

type stubValidator struct {
	err             error
	contractVersion string
}

func (v stubValidator) Validate(string, any) error { return v.err }

func (v stubValidator) ContractVersion() string {
	if v.contractVersion == "" {
		return "0.4.0"
	}
	return v.contractVersion
}

type capturedMessage struct {
	topic    string
	envelope ports.Envelope
}

type stubPublisher struct {
	messages []capturedMessage
	err      error
}

func (p *stubPublisher) Publish(_ context.Context, topic string, envelope ports.Envelope) error {
	p.messages = append(p.messages, capturedMessage{topic: topic, envelope: envelope})
	return p.err
}

type stubIDs struct {
	next int
}

func (s *stubIDs) New() (string, error) {
	s.next++
	return "ack-" + string(rune('0'+s.next)), nil
}

func newHandler(t *testing.T, service Service, publisher Publisher, validator Validator) *Handler {
	t.Helper()
	handler, err := NewHandler(
		service,
		publisher,
		validator,
		&stubIDs{},
		clock.NewFake(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewHandler() error = %v", err)
	}
	return handler
}

const registrationPayload = `{
  "registration_id": "registration-001",
  "contract_version": "0.4.0",
  "neotask_instance_id": "neotask-001",
  "worker_id": "worker-001",
  "worker_instance_id": "worker-instance-001",
  "runtime_version": "1.3.3",
  "advertisements": [{"advertisement_id": "advertisement-001"}],
  "registered_at": "2026-12-03T09:59:00Z",
  "expires_at": "2026-12-03T10:10:00Z"
}`

func TestHandleRegistrationMapsMessage(t *testing.T) {
	service := &stubService{}
	handler := newHandler(t, service, &stubPublisher{}, stubValidator{})

	err := handler.HandleRegistration(context.Background(), ports.Envelope{
		MessageID: "registration-001",
		Type:      protocol.TypeRuntimeRegister,
		Payload:   json.RawMessage(registrationPayload),
	})
	if err != nil {
		t.Fatalf("HandleRegistration() error = %v", err)
	}
	if service.registerInput.WorkerInstanceID != "worker-instance-001" ||
		service.registerInput.RuntimeVersion != "1.3.3" ||
		service.registerInput.Fingerprint == "" {
		t.Fatalf("unexpected register input: %+v", service.registerInput)
	}
	if !service.registerInput.RegisteredAt.Equal(time.Date(2026, 12, 3, 9, 59, 0, 0, time.UTC)) {
		t.Errorf("registered_at = %v", service.registerInput.RegisteredAt)
	}
}

func TestHandleRegistrationRejectsContractVersionMismatch(t *testing.T) {
	service := &stubService{}
	handler := newHandler(t, service, &stubPublisher{}, stubValidator{contractVersion: "0.4.0"})
	mismatched := strings.Replace(registrationPayload, `"contract_version": "0.4.0"`,
		`"contract_version": "0.3.0"`, 1)

	err := handler.HandleRegistration(context.Background(), ports.Envelope{
		MessageID: "registration-001",
		Type:      protocol.TypeRuntimeRegister,
		Payload:   json.RawMessage(mismatched),
	})
	if !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("HandleRegistration() error = %v, want ErrInvalidMessage", err)
	}
	if service.registerInput.WorkerInstanceID != "" {
		t.Fatalf("mismatched contract version must not register: %+v", service.registerInput)
	}
}

const heartbeatPayload = `{
  "heartbeat_id": "heartbeat-001",
  "subject_type": "WORKER_INSTANCE",
  "subject_id": "worker-instance-001",
  "sequence": 3,
  "sent_at": "2026-12-03T10:00:01Z",
  "worker_id": "worker-001",
  "worker_instance_id": "worker-instance-001",
  "worker_status": "READY"
}`

func TestHandleHeartbeatPublishesAcknowledgement(t *testing.T) {
	service := &stubService{heartbeatApply: true}
	publisher := &stubPublisher{}
	handler := newHandler(t, service, publisher, stubValidator{})

	err := handler.HandleHeartbeat(context.Background(), ports.Envelope{
		MessageID: "heartbeat-001",
		Type:      protocol.TypeRuntimeHeartbeat,
		Payload:   json.RawMessage(heartbeatPayload),
	})
	if err != nil {
		t.Fatalf("HandleHeartbeat() error = %v", err)
	}
	if service.heartbeatInput.Sequence != 3 || service.heartbeatInput.Status != registry.StatusReady {
		t.Fatalf("unexpected heartbeat input: %+v", service.heartbeatInput)
	}
	if len(publisher.messages) != 1 || publisher.messages[0].topic != protocol.TopicHeartbeatAckOut {
		t.Fatalf("unexpected published messages: %+v", publisher.messages)
	}

	var ack heartbeatAcknowledgement
	if err := json.Unmarshal(publisher.messages[0].envelope.Payload, &ack); err != nil {
		t.Fatalf("decode ack: %v", err)
	}
	if ack.AcknowledgementStatus != "RECEIVED" || ack.HeartbeatID != "heartbeat-001" || ack.Sequence != 3 {
		t.Fatalf("unexpected ack: %+v", ack)
	}
	if !ack.AcknowledgedAt.Equal(time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)) {
		t.Errorf("acknowledged_at = %v", ack.AcknowledgedAt)
	}
}

func TestHandleHeartbeatRejectsUnknownWorker(t *testing.T) {
	service := &stubService{heartbeatErr: ports.ErrNotFound}
	publisher := &stubPublisher{}
	handler := newHandler(t, service, publisher, stubValidator{})

	err := handler.HandleHeartbeat(context.Background(), ports.Envelope{
		MessageID: "heartbeat-001",
		Type:      protocol.TypeRuntimeHeartbeat,
		Payload:   json.RawMessage(heartbeatPayload),
	})
	if err != nil {
		t.Fatalf("HandleHeartbeat() error = %v", err)
	}
	var ack heartbeatAcknowledgement
	if err := json.Unmarshal(publisher.messages[0].envelope.Payload, &ack); err != nil {
		t.Fatalf("decode ack: %v", err)
	}
	if ack.AcknowledgementStatus != "REJECTED" || ack.RejectionReason != "unknown_worker_instance" {
		t.Fatalf("unexpected ack: %+v", ack)
	}
}

func TestInvalidSchemaReturnsPermanentError(t *testing.T) {
	handler := newHandler(t, &stubService{}, &stubPublisher{}, stubValidator{err: errors.New("schema violation")})

	err := handler.HandleRegistration(context.Background(), ports.Envelope{
		MessageID: "registration-001",
		Type:      protocol.TypeRuntimeRegister,
		Payload:   json.RawMessage(registrationPayload),
	})
	if !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("HandleRegistration() error = %v, want ErrInvalidMessage", err)
	}
}

func TestMessageIDMustMatchPayloadID(t *testing.T) {
	handler := newHandler(t, &stubService{}, &stubPublisher{}, stubValidator{})

	err := handler.HandleHeartbeat(context.Background(), ports.Envelope{
		MessageID: "different",
		Type:      protocol.TypeRuntimeHeartbeat,
		Payload:   json.RawMessage(heartbeatPayload),
	})
	if !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("HandleHeartbeat() error = %v, want ErrInvalidMessage", err)
	}
}
