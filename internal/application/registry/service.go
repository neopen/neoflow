// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package registryapp 编排 NeoTask 运行时注册与心跳用例。
package registryapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/registry"
)

// RegisterInput 是已通过 Schema 校验的注册请求。
type RegisterInput struct {
	RegistrationID    string
	NeoTaskInstanceID string
	WorkerID          string
	WorkerInstanceID  string
	RuntimeVersion    string
	Advertisements    json.RawMessage
	SandboxSupport    json.RawMessage
	RegisteredAt      time.Time
	ExpiresAt         time.Time
	Fingerprint       string
}

// HeartbeatInput 是已通过 Schema 校验的心跳请求。
type HeartbeatInput struct {
	HeartbeatID          string
	SubjectID            string
	WorkerInstanceID     string
	Sequence             uint64
	Status               registry.Status
	ActiveExecutionCount *int
	QueuedExecutionCount *int
	SentAt               time.Time
}

const defaultHeartbeatTTL = 30 * time.Second

// Service 编排实例注册与心跳，依赖端口注入以隔离存储实现。
type Service struct {
	tx           ports.Transactor
	clock        ports.Clock
	heartbeatTTL time.Duration
}

// NewService 构造注册服务，所有依赖必须非空。
func NewService(tx ports.Transactor, clock ports.Clock) (*Service, error) {
	if tx == nil || clock == nil {
		return nil, fmt.Errorf("registry service: dependencies must not be nil")
	}
	return &Service{tx: tx, clock: clock, heartbeatTTL: defaultHeartbeatTTL}, nil
}

// WithHeartbeatTTL 覆盖心跳续期后的注册有效期；非正值保持默认。
func (s *Service) WithHeartbeatTTL(ttl time.Duration) *Service {
	if ttl > 0 {
		s.heartbeatTTL = ttl
	}
	return s
}

// Register 幂等注册实例：相同 registration_id 返回同一实例，不重复创建。
func (s *Service) Register(ctx context.Context, input RegisterInput) (*registry.WorkerInstance, bool, error) {
	if input.Fingerprint == "" {
		return nil, false, fmt.Errorf("register: fingerprint must not be empty")
	}
	now := s.clock.Now()
	expiresAt := input.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = now.Add(s.heartbeatTTL)
	}
	var (
		result  *registry.WorkerInstance
		created bool
	)

	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		existing, err := store.Workers().GetByRegistration(ctx, input.RegistrationID)
		switch {
		case err == nil:
			if existing.WorkerInstanceID != input.WorkerInstanceID || existing.RegistrationHash != input.Fingerprint {
				return fmt.Errorf("%w: registration %s", registry.ErrRegistrationConflict, input.RegistrationID)
			}
			result = existing
			return nil
		case !errors.Is(err, ports.ErrNotFound):
			return err
		}

		params := registry.RegisterParams{
			WorkerInstanceID:  input.WorkerInstanceID,
			NeoTaskInstanceID: input.NeoTaskInstanceID,
			WorkerID:          input.WorkerID,
			RuntimeVersion:    input.RuntimeVersion,
			RegistrationID:    input.RegistrationID,
			RegistrationHash:  input.Fingerprint,
			Advertisements:    input.Advertisements,
			SandboxSupport:    input.SandboxSupport,
			RegisteredAt:      input.RegisteredAt,
			ExpiresAt:         expiresAt,
			Now:               now,
		}

		current, err := store.Workers().Get(ctx, input.WorkerInstanceID)
		switch {
		case err == nil:
			if err := current.ReRegister(params); err != nil {
				return err
			}
			if err := store.Workers().Update(ctx, current, current.Revision-1); err != nil {
				return err
			}
			result = current
			return nil
		case !errors.Is(err, ports.ErrNotFound):
			return err
		}

		instance, err := registry.Register(params)
		if err != nil {
			return err
		}
		if err := store.Workers().Create(ctx, instance); err != nil {
			return err
		}
		result = instance
		created = true
		return nil
	})
	if err != nil {
		return nil, false, fmt.Errorf("register worker %s: %w", input.WorkerInstanceID, err)
	}
	return result, created, nil
}

// Heartbeat 推进实例序号并更新状态；重复或更旧序号被安全丢弃。
func (s *Service) Heartbeat(ctx context.Context, input HeartbeatInput) (bool, error) {
	now := s.clock.Now()
	var applied bool
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		instance, err := store.Workers().Get(ctx, input.WorkerInstanceID)
		if err != nil {
			return err
		}
		expectedRevision := instance.Revision
		applied, err = instance.ApplyHeartbeat(input.SubjectID, input.Sequence, input.Status, registry.HeartbeatLoad{
			ActiveExecutionCount: input.ActiveExecutionCount,
			QueuedExecutionCount: input.QueuedExecutionCount,
		}, input.SentAt, now)
		if err != nil {
			return err
		}
		if !applied {
			return nil
		}
		instance.ExpiresAt = now.Add(s.heartbeatTTL)
		return store.Workers().Update(ctx, instance, expectedRevision)
	}); err != nil {
		return false, fmt.Errorf("heartbeat worker %s: %w", input.WorkerInstanceID, err)
	}
	return applied, nil
}

// ExpireStaleWorkers 把心跳过期的实例标记为 UNAVAILABLE，停止新派发，并返回过期实例标识。
func (s *Service) ExpireStaleWorkers(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 {
		limit = 100
	}
	now := s.clock.Now()
	expired := make([]string, 0, limit)
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		listed, err := store.Workers().ListExpiredActive(ctx, now, limit)
		if err != nil {
			return err
		}
		for _, candidate := range listed {
			instance, err := store.Workers().Get(ctx, candidate.WorkerInstanceID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					continue
				}
				return err
			}
			if instance.ExpiresAt.IsZero() || instance.ExpiresAt.After(now) {
				continue
			}
			if instance.Status == registry.StatusStopped || instance.Status == registry.StatusUnavailable {
				continue
			}
			expected := instance.Revision
			if err := instance.MarkUnavailable(now); err != nil {
				return err
			}
			if err := store.Workers().Update(ctx, instance, expected); err != nil {
				return err
			}
			expired = append(expired, instance.WorkerInstanceID)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("expire stale workers: %w", err)
	}
	return expired, nil
}
