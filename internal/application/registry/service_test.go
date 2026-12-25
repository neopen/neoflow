// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package registryapp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
)

func newRegistryService(t *testing.T) (*Service, *clock.Fake, *memory.Store) {
	t.Helper()
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	fake := clock.NewFake(now)
	store := memory.NewStore()
	service, err := NewService(store, fake)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	return service, fake, store
}

func registrationInput(fingerprint string) RegisterInput {
	return RegisterInput{
		RegistrationID:    "registration-001",
		NeoTaskInstanceID: "neotask-001",
		WorkerID:          "worker-001",
		WorkerInstanceID:  "worker-instance-001",
		RuntimeVersion:    "1.3.3",
		Advertisements:    json.RawMessage(`[{"advertisement_id":"a"}]`),
		RegisteredAt:      time.Date(2026, 12, 3, 9, 59, 0, 0, time.UTC),
		ExpiresAt:         time.Date(2026, 12, 3, 10, 10, 0, 0, time.UTC),
		Fingerprint:       fingerprint,
	}
}

func TestRegisterIsIdempotentByRegistrationID(t *testing.T) {
	service, _, _ := newRegistryService(t)
	ctx := context.Background()

	first, created, err := service.Register(ctx, registrationInput("hash-001"))
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if !created || first.WorkerInstanceID != "worker-instance-001" {
		t.Fatalf("unexpected first registration: created=%v, %+v", created, first)
	}

	second, created, err := service.Register(ctx, registrationInput("hash-001"))
	if err != nil {
		t.Fatalf("duplicate Register() error = %v", err)
	}
	if created || second.RegistrationID != first.RegistrationID {
		t.Fatalf("duplicate registration not idempotent: created=%v, %+v", created, second)
	}

	_, _, err = service.Register(ctx, registrationInput("different"))
	if !errors.Is(err, registry.ErrRegistrationConflict) {
		t.Fatalf("conflicting Register() error = %v, want ErrRegistrationConflict", err)
	}
}

func TestReRegisterSameWorkerResetsHeartbeatSequence(t *testing.T) {
	service, fake, _ := newRegistryService(t)
	ctx := context.Background()

	first, _, err := service.Register(ctx, registrationInput("hash-001"))
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if _, err := service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID:      "heartbeat-001",
		SubjectID:        first.WorkerInstanceID,
		WorkerInstanceID: first.WorkerInstanceID,
		Sequence:         4,
		Status:           registry.StatusReady,
		SentAt:           fake.Now(),
	}); err != nil {
		t.Fatalf("Heartbeat() error = %v", err)
	}

	input := registrationInput("hash-002")
	input.RegistrationID = "registration-002"
	reRegistered, created, err := service.Register(ctx, input)
	if err != nil {
		t.Fatalf("re-register error = %v", err)
	}
	if created {
		t.Fatal("re-register must not report created")
	}
	if reRegistered.Sequence != 0 || reRegistered.RegistrationID != "registration-002" {
		t.Fatalf("unexpected re-registered instance: %+v", reRegistered)
	}
}

func TestHeartbeatAppliesNewSequenceAndIgnoresOld(t *testing.T) {
	service, fake, _ := newRegistryService(t)
	ctx := context.Background()

	instance, _, err := service.Register(ctx, registrationInput("hash-001"))
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	applied, err := service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID:      "heartbeat-001",
		SubjectID:        instance.WorkerInstanceID,
		WorkerInstanceID: instance.WorkerInstanceID,
		Sequence:         2,
		Status:           registry.StatusBusy,
		SentAt:           fake.Now(),
	})
	if err != nil || !applied {
		t.Fatalf("Heartbeat() applied=%v error=%v", applied, err)
	}

	applied, err = service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID:      "heartbeat-002",
		SubjectID:        instance.WorkerInstanceID,
		WorkerInstanceID: instance.WorkerInstanceID,
		Sequence:         2,
		Status:           registry.StatusReady,
		SentAt:           fake.Now(),
	})
	if err != nil || applied {
		t.Fatalf("stale Heartbeat() applied=%v error=%v", applied, err)
	}
}

func TestHeartbeatRejectsUnknownWorker(t *testing.T) {
	service, fake, _ := newRegistryService(t)
	_, err := service.Heartbeat(context.Background(), HeartbeatInput{
		HeartbeatID:      "heartbeat-001",
		SubjectID:        "missing",
		WorkerInstanceID: "missing",
		Sequence:         1,
		SentAt:           fake.Now(),
	})
	if !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("Heartbeat() error = %v, want ErrNotFound", err)
	}
}

func TestExpireStaleWorkerMarksUnavailableAndRejoinRecovers(t *testing.T) {
	service, fake, store := newRegistryService(t)
	ctx := context.Background()
	instance, _, err := service.Register(ctx, registrationInput("hash-001"))
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if _, err := service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID: "heartbeat-001", SubjectID: instance.WorkerInstanceID,
		WorkerInstanceID: instance.WorkerInstanceID, Sequence: 1,
		Status: registry.StatusReady, SentAt: fake.Now(),
	}); err != nil {
		t.Fatalf("Heartbeat() error = %v", err)
	}

	fake.Set(instance.ExpiresAt.Add(time.Second))
	expired, err := service.ExpireStaleWorkers(ctx, 10)
	if err != nil || len(expired) != 1 || expired[0] != instance.WorkerInstanceID {
		t.Fatalf("ExpireStaleWorkers() = %v, %v", expired, err)
	}
	var marked *registry.WorkerInstance
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Workers().Get(ctx, instance.WorkerInstanceID)
		marked = item
		return err
	}); err != nil {
		t.Fatalf("load worker: %v", err)
	}
	if marked.Status != registry.StatusUnavailable {
		t.Fatalf("worker status = %s, want UNAVAILABLE", marked.Status)
	}

	rejoin := registrationInput("hash-002")
	rejoin.RegistrationID = "registration-002"
	rejoin.RegisteredAt = fake.Now()
	rejoin.ExpiresAt = fake.Now().Add(10 * time.Minute)
	if _, created, err := service.Register(ctx, rejoin); err != nil || created {
		t.Fatalf("re-register = created %v, error %v", created, err)
	}
	applied, err := service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID: "heartbeat-002", SubjectID: instance.WorkerInstanceID,
		WorkerInstanceID: instance.WorkerInstanceID, Sequence: 1,
		Status: registry.StatusReady, SentAt: fake.Now(),
	})
	if err != nil || !applied {
		t.Fatalf("rejoin heartbeat = %v, %v", applied, err)
	}
}

func TestHeartbeatExtendsRegistrationExpiry(t *testing.T) {
	service, fake, store := newRegistryService(t)
	ctx := context.Background()
	instance, _, err := service.Register(ctx, registrationInput("hash-001"))
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	if _, err := service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID: "heartbeat-001", SubjectID: instance.WorkerInstanceID,
		WorkerInstanceID: instance.WorkerInstanceID, Sequence: 1,
		Status: registry.StatusReady, SentAt: fake.Now(),
	}); err != nil {
		t.Fatalf("Heartbeat() error = %v", err)
	}
	fake.Set(fake.Now().Add(20 * time.Second))
	if _, err := service.Heartbeat(ctx, HeartbeatInput{
		HeartbeatID: "heartbeat-002", SubjectID: instance.WorkerInstanceID,
		WorkerInstanceID: instance.WorkerInstanceID, Sequence: 2,
		Status: registry.StatusReady, SentAt: fake.Now(),
	}); err != nil {
		t.Fatalf("second Heartbeat() error = %v", err)
	}
	var refreshed *registry.WorkerInstance
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Workers().Get(ctx, instance.WorkerInstanceID)
		refreshed = item
		return err
	}); err != nil {
		t.Fatalf("load worker: %v", err)
	}
	if want := fake.Now().Add(defaultHeartbeatTTL); !refreshed.ExpiresAt.Equal(want) {
		t.Fatalf("ExpiresAt = %s, want %s", refreshed.ExpiresAt, want)
	}
}
