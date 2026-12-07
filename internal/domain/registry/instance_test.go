// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package registry

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func newInstance(t *testing.T) *WorkerInstance {
	t.Helper()
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	instance, err := Register(RegisterParams{
		WorkerInstanceID:  "worker-instance-001",
		NeoTaskInstanceID: "neotask-001",
		WorkerID:          "worker-001",
		RuntimeVersion:    "1.3.3",
		RegistrationID:    "registration-001",
		RegistrationHash:  "hash-001",
		Advertisements:    json.RawMessage(`[{"advertisement_id":"a"}]`),
		RegisteredAt:      now,
		ExpiresAt:         now.Add(10 * time.Minute),
		Now:               now,
	})
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	return instance
}

func TestRegisterValidatesSandboxSupport(t *testing.T) {
	now := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	base := RegisterParams{
		WorkerInstanceID:  "worker-instance-001",
		NeoTaskInstanceID: "neotask-001",
		WorkerID:          "worker-001",
		RuntimeVersion:    "2.0.0",
		RegistrationID:    "registration-001",
		RegistrationHash:  "hash-001",
		Advertisements:    json.RawMessage(`[{"advertisement_id":"a"}]`),
		RegisteredAt:      now,
		ExpiresAt:         now.Add(10 * time.Minute),
		Now:               now,
	}

	invalid := base
	invalid.SandboxSupport = json.RawMessage(`{
		"supported_isolation_levels": [],
		"supported_network_modes": ["DENY_ALL"],
		"supported_file_system_modes": ["EPHEMERAL"],
		"supported_secrets_modes": ["NONE"]
	}`)
	if _, err := Register(invalid); err == nil {
		t.Fatal("Register() error = nil, want invalid sandbox support error")
	}

	valid := base
	valid.SandboxSupport = json.RawMessage(`{
		"supported_isolation_levels": ["CONTAINER"],
		"supported_network_modes": ["DENY_ALL"],
		"supported_file_system_modes": ["EPHEMERAL"],
		"supported_secrets_modes": ["NONE"]
	}`)
	instance, err := Register(valid)
	if err != nil {
		t.Fatalf("Register() error = %v", err)
	}
	clone := instance.Clone()
	clone.SandboxSupport[0] = '['
	if instance.SandboxSupport[0] != '{' {
		t.Fatalf("clone mutation leaked into source: %s", instance.SandboxSupport)
	}
}

func TestRegisterStartsInStartingState(t *testing.T) {
	instance := newInstance(t)
	if instance.Status != StatusStarting || instance.Revision != 1 || instance.Sequence != 0 {
		t.Fatalf("unexpected instance: %+v", instance)
	}
}

func TestApplyHeartbeatAdvancesSequenceAndStatus(t *testing.T) {
	instance := newInstance(t)
	now := instance.RegisteredAt.Add(time.Minute)

	applied, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 2, StatusReady, HeartbeatLoad{}, now, now)
	if err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}
	if !applied || instance.Sequence != 2 || instance.Status != StatusReady || instance.Revision != 2 {
		t.Fatalf("unexpected instance after heartbeat: %+v", instance)
	}
	if !instance.LastHeartbeatAt.Equal(now) {
		t.Errorf("last heartbeat = %v, want %v", instance.LastHeartbeatAt, now)
	}
}

func TestApplyHeartbeatDiscardsStaleSequence(t *testing.T) {
	instance := newInstance(t)
	now := instance.RegisteredAt.Add(time.Minute)
	if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 5, StatusReady, HeartbeatLoad{}, now, now); err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}

	applied, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 5, StatusBusy, HeartbeatLoad{}, now.Add(time.Second), now.Add(time.Second))
	if err != nil {
		t.Fatalf("stale ApplyHeartbeat() error = %v", err)
	}
	if applied || instance.Status != StatusReady || instance.Sequence != 5 {
		t.Fatalf("stale heartbeat changed state: %+v", instance)
	}
}

func TestApplyHeartbeatRejectsMismatchedSubject(t *testing.T) {
	instance := newInstance(t)
	now := instance.RegisteredAt.Add(time.Minute)

	_, err := instance.ApplyHeartbeat("other-instance", 2, StatusReady, HeartbeatLoad{}, now, now)
	if !errors.Is(err, ErrSubjectMismatch) {
		t.Fatalf("ApplyHeartbeat() error = %v, want ErrSubjectMismatch", err)
	}
}

func TestMarkUnavailableAfterHeartbeatExpiry(t *testing.T) {
	instance := newInstance(t)
	if err := instance.MarkUnavailable(instance.ExpiresAt.Add(-time.Second)); err == nil {
		t.Fatal("MarkUnavailable() error = nil before expiry")
	}
	revision := instance.Revision
	if err := instance.MarkUnavailable(instance.ExpiresAt.Add(time.Second)); err != nil {
		t.Fatalf("MarkUnavailable() error = %v", err)
	}
	if instance.Status != StatusUnavailable || instance.Revision != revision+1 {
		t.Fatalf("instance = %+v", instance)
	}
}

func TestApplyHeartbeatRejectsExpiredRegistration(t *testing.T) {
	instance := newInstance(t)
	now := instance.ExpiresAt.Add(time.Second)

	_, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 2, StatusReady, HeartbeatLoad{}, now, now)
	if !errors.Is(err, ErrRegistrationExpired) {
		t.Fatalf("ApplyHeartbeat() error = %v, want ErrRegistrationExpired", err)
	}
}

func TestReRegisterResetsSequence(t *testing.T) {
	instance := newInstance(t)
	now := instance.RegisteredAt.Add(time.Minute)
	if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 8, StatusReady, HeartbeatLoad{}, now, now); err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}

	if err := instance.ReRegister(RegisterParams{
		WorkerInstanceID:  instance.WorkerInstanceID,
		NeoTaskInstanceID: "neotask-002",
		WorkerID:          "worker-002",
		RuntimeVersion:    "1.4.0",
		RegistrationID:    "registration-002",
		RegistrationHash:  "hash-002",
		Advertisements:    json.RawMessage(`[{"advertisement_id":"b"}]`),
		RegisteredAt:      now,
		Now:               now,
	}); err != nil {
		t.Fatalf("ReRegister() error = %v", err)
	}
	if instance.Sequence != 0 || instance.Status != StatusStarting || instance.Revision != 3 {
		t.Fatalf("unexpected instance after re-register: %+v", instance)
	}
	if instance.RegistrationID != "registration-002" || instance.NeoTaskInstanceID != "neotask-002" {
		t.Fatalf("registration fields not replaced: %+v", instance)
	}
}
