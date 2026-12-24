// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package registrymsg 处理 NeoTask 注册与心跳消息，是 Redis 等传输适配器的业务入口。
package registrymsg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	registryapp "github.com/neopen/neoflow/internal/application/registry"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/protocol"
)

// Validator 校验 Shared Contracts 实例，由契约注册表实现。
type Validator interface {
	Validate(schemaID string, instance any) error
	ContractVersion() string
}

// Service 是注册与心跳用例的抽象，便于测试替换。
type Service interface {
	Register(ctx context.Context, input registryapp.RegisterInput) (*registry.WorkerInstance, bool, error)
	Heartbeat(ctx context.Context, input registryapp.HeartbeatInput) (bool, error)
}

// Publisher 发送心跳确认等响应消息。
type Publisher interface {
	Publish(ctx context.Context, topic string, envelope ports.Envelope) error
}

// Handler 将传输信封映射为应用用例，并发布协议响应。
type Handler struct {
	service   Service
	publisher Publisher
	validator Validator
	ids       ports.IDGenerator
	clock     ports.Clock
	logger    *slog.Logger
}

// NewHandler 构造消息处理器，依赖均不可为空。
func NewHandler(service Service, publisher Publisher, validator Validator, ids ports.IDGenerator, clock ports.Clock, logger *slog.Logger) (*Handler, error) {
	if service == nil || publisher == nil || validator == nil || ids == nil || clock == nil || logger == nil {
		return nil, errors.New("registry message handler: dependencies must not be nil")
	}
	return &Handler{service: service, publisher: publisher, validator: validator, ids: ids, clock: clock, logger: logger}, nil
}

type registrationMessage struct {
	RegistrationID    string          `json:"registration_id"`
	ContractVersion   string          `json:"contract_version"`
	NeoTaskInstanceID string          `json:"neotask_instance_id"`
	WorkerID          string          `json:"worker_id"`
	WorkerInstanceID  string          `json:"worker_instance_id"`
	RuntimeVersion    string          `json:"runtime_version"`
	Advertisements    json.RawMessage `json:"advertisements"`
	SandboxSupport    json.RawMessage `json:"sandbox_support"`
	RegisteredAt      time.Time       `json:"registered_at"`
	ExpiresAt         *time.Time      `json:"expires_at"`
}

type heartbeatMessage struct {
	HeartbeatID          string    `json:"heartbeat_id"`
	SubjectType          string    `json:"subject_type"`
	SubjectID            string    `json:"subject_id"`
	Sequence             uint64    `json:"sequence"`
	SentAt               time.Time `json:"sent_at"`
	WorkerID             string    `json:"worker_id"`
	WorkerInstanceID     string    `json:"worker_instance_id"`
	WorkerStatus         string    `json:"worker_status"`
	ActiveExecutionCount *int      `json:"active_execution_count"`
	QueuedExecutionCount *int      `json:"queued_execution_count"`
}

type heartbeatAcknowledgement struct {
	AcknowledgementID     string    `json:"acknowledgement_id"`
	HeartbeatID           string    `json:"heartbeat_id"`
	WorkerInstanceID      string    `json:"worker_instance_id"`
	Sequence              uint64    `json:"sequence"`
	AcknowledgementStatus string    `json:"acknowledgement_status"`
	AcknowledgedAt        time.Time `json:"acknowledged_at"`
	RejectionReason       string    `json:"rejection_reason,omitempty"`
}

// HandleRegistration 处理 runtime.register；注册本身没有独立确认，后续心跳承载结果。
func (h *Handler) HandleRegistration(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeRuntimeRegister {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	document, err := decodeDocument(envelope.Payload, protocol.SchemaRuntimeRegistration, h.validator)
	if err != nil {
		return err
	}
	var message registrationMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode registration: %w", ports.ErrInvalidMessage, err)
	}
	if envelope.MessageID != message.RegistrationID {
		return fmt.Errorf("%w: message_id must equal registration_id", ports.ErrInvalidMessage)
	}
	if expectedVersion := strings.TrimSpace(h.validator.ContractVersion()); expectedVersion != "" &&
		strings.TrimSpace(message.ContractVersion) != expectedVersion {
		return fmt.Errorf("%w: unsupported contract_version %q (expected %q)",
			ports.ErrInvalidMessage, message.ContractVersion, expectedVersion)
	}

	var expiresAt time.Time
	if message.ExpiresAt != nil {
		expiresAt = *message.ExpiresAt
	}
	instance, created, err := h.service.Register(ctx, registryapp.RegisterInput{
		RegistrationID:    message.RegistrationID,
		NeoTaskInstanceID: message.NeoTaskInstanceID,
		WorkerID:          message.WorkerID,
		WorkerInstanceID:  message.WorkerInstanceID,
		RuntimeVersion:    message.RuntimeVersion,
		Advertisements:    message.Advertisements,
		SandboxSupport:    message.SandboxSupport,
		RegisteredAt:      message.RegisteredAt,
		ExpiresAt:         expiresAt,
		Fingerprint:       fingerprint(document),
	})
	if err != nil {
		if errors.Is(err, registry.ErrRegistrationConflict) {
			return fmt.Errorf("%w: %w", ports.ErrInvalidMessage, err)
		}
		return err
	}

	h.logger.Info("worker registered",
		"worker_instance_id", instance.WorkerInstanceID,
		"neotask_instance_id", instance.NeoTaskInstanceID,
		"registration_id", instance.RegistrationID,
		"created", created)
	return nil
}

// HandleHeartbeat 处理 runtime.heartbeat，并发布 RECEIVED/REJECTED 确认。
func (h *Handler) HandleHeartbeat(ctx context.Context, envelope ports.Envelope) error {
	if envelope.Type != protocol.TypeRuntimeHeartbeat {
		return fmt.Errorf("%w: unexpected type %q", ports.ErrInvalidMessage, envelope.Type)
	}
	if _, err := decodeDocument(envelope.Payload, protocol.SchemaWorkerHeartbeat, h.validator); err != nil {
		return err
	}
	var message heartbeatMessage
	if err := json.Unmarshal(envelope.Payload, &message); err != nil {
		return fmt.Errorf("%w: decode heartbeat: %w", ports.ErrInvalidMessage, err)
	}
	if envelope.MessageID != message.HeartbeatID {
		return fmt.Errorf("%w: message_id must equal heartbeat_id", ports.ErrInvalidMessage)
	}

	applied, err := h.service.Heartbeat(ctx, registryapp.HeartbeatInput{
		HeartbeatID:          message.HeartbeatID,
		SubjectID:            message.SubjectID,
		WorkerInstanceID:     message.WorkerInstanceID,
		Sequence:             message.Sequence,
		Status:               registry.Status(message.WorkerStatus),
		ActiveExecutionCount: message.ActiveExecutionCount,
		QueuedExecutionCount: message.QueuedExecutionCount,
		SentAt:               message.SentAt,
	})

	status := "RECEIVED"
	reason := ""
	if err != nil {
		switch {
		case errors.Is(err, ports.ErrNotFound):
			status = "REJECTED"
			reason = "unknown_worker_instance"
		case errors.Is(err, registry.ErrSubjectMismatch):
			status = "REJECTED"
			reason = "subject_mismatch"
		case errors.Is(err, registry.ErrRegistrationExpired):
			status = "REJECTED"
			reason = "registration_expired"
		default:
			return err
		}
	}

	if err := h.publishAcknowledgement(ctx, message, status, reason); err != nil {
		return err
	}
	h.logger.Debug("worker heartbeat handled",
		"worker_instance_id", message.WorkerInstanceID,
		"sequence", message.Sequence,
		"applied", applied,
		"status", status,
		"reason", reason)
	return nil
}

func (h *Handler) publishAcknowledgement(ctx context.Context, message heartbeatMessage, status, reason string) error {
	ackID, err := h.ids.New()
	if err != nil {
		return fmt.Errorf("generate heartbeat acknowledgement id: %w", err)
	}
	ack := heartbeatAcknowledgement{
		AcknowledgementID:     ackID,
		HeartbeatID:           message.HeartbeatID,
		WorkerInstanceID:      message.WorkerInstanceID,
		Sequence:              message.Sequence,
		AcknowledgementStatus: status,
		AcknowledgedAt:        h.clock.Now().UTC(),
		RejectionReason:       reason,
	}
	payload, err := json.Marshal(ack)
	if err != nil {
		return fmt.Errorf("encode heartbeat acknowledgement: %w", err)
	}
	var document any
	if err := json.Unmarshal(payload, &document); err != nil {
		return fmt.Errorf("decode heartbeat acknowledgement: %w", err)
	}
	if err := h.validator.Validate(protocol.SchemaHeartbeatAck, document); err != nil {
		return fmt.Errorf("validate heartbeat acknowledgement: %w", err)
	}
	if err := h.publisher.Publish(ctx, protocol.TopicHeartbeatAckOut, ports.Envelope{
		MessageID: ack.AcknowledgementID,
		Type:      protocol.TypeHeartbeatAck,
		Subject:   message.WorkerInstanceID,
		Payload:   payload,
	}); err != nil {
		return fmt.Errorf("publish heartbeat acknowledgement: %w", err)
	}
	return nil
}

func decodeDocument(payload json.RawMessage, schemaID string, validator Validator) (any, error) {
	var document any
	if err := json.Unmarshal(payload, &document); err != nil {
		return nil, fmt.Errorf("%w: decode payload: %w", ports.ErrInvalidMessage, err)
	}
	if err := validator.Validate(schemaID, document); err != nil {
		return nil, fmt.Errorf("%w: %w", ports.ErrInvalidMessage, err)
	}
	return document, nil
}

func fingerprint(document any) string {
	canonical, err := json.Marshal(document)
	if err != nil {
		canonical = []byte(fmt.Sprintf("%v", document))
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}
