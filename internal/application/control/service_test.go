// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package controlapp

import (
	"context"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
)

type stubTerminator struct {
	calls  int
	runID  string
	code   string
	reason string
	err    error
}

func (s *stubTerminator) FailRunForControl(_ context.Context, _ ports.Store, runID, code, reason string) error {
	s.calls++
	s.runID = runID
	s.code = code
	s.reason = reason
	return s.err
}

type controlFixture struct {
	service    *Service
	store      *memory.Store
	terminator *stubTerminator
}

func newControlServiceFixture(t *testing.T) *controlFixture {
	t.Helper()
	return newControlServiceFixtureWith(t, "CANCEL", nil)
}

func newControlServiceFixtureWith(t *testing.T, command string, deadline *time.Time) *controlFixture {
	t.Helper()
	store := memory.NewStore()
	requestedAt := time.Now().UTC()
	if deadline != nil {
		requestedAt = deadline.Add(-time.Minute)
	}
	record, err := control.New(control.NewParams{
		ID: "control-1", TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		AssignmentID: "assignment-1", ExecutionID: "exec-1", CommandType: command,
		FencingToken: 1, RequestedAt: requestedAt, ApplyDeadlineAt: deadline,
	})
	if err != nil {
		t.Fatalf("control.New() error = %v", err)
	}
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Controls().Create(ctx, record)
	}); err != nil {
		t.Fatalf("create control: %v", err)
	}
	terminator := &stubTerminator{}
	service, err := NewService(store, clock.System{}, terminator)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	return &controlFixture{service: service, store: store, terminator: terminator}
}

func TestHandleControlAcknowledgementAndResult(t *testing.T) {
	fx := newControlServiceFixture(t)
	ctx := context.Background()

	applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "ACCEPTED",
	})
	if err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "ACCEPTED",
	}); err != nil || applied {
		t.Fatalf("duplicate acknowledgement = %v, %v", applied, err)
	}

	applied, err = fx.service.HandleResult(ctx, ResultInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "COMPLETED", Message: "worker stopped",
	})
	if err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "COMPLETED",
	}); err != nil || applied {
		t.Fatalf("duplicate result = %v, %v", applied, err)
	}

	var saved *control.Request
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Controls().Get(ctx, "control-1")
		saved = item
		return err
	}); err != nil {
		t.Fatalf("load control: %v", err)
	}
	if saved.Status != control.StatusCompleted || saved.ResultMessage != "worker stopped" || saved.CompletedAt == nil {
		t.Fatalf("saved control = %+v", saved)
	}
	if fx.terminator.calls != 0 {
		t.Fatalf("terminator calls = %d, want 0", fx.terminator.calls)
	}
}

func TestHandleControlRejectionAndStaleSubject(t *testing.T) {
	fx := newControlServiceFixture(t)
	ctx := context.Background()

	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "other-execution", Status: "ACCEPTED",
	}); err != nil || applied {
		t.Fatalf("stale subject acknowledgement = %v, %v", applied, err)
	}
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "REJECTED", RejectionCode: "INVALID_TARGET",
	}); err != nil || !applied {
		t.Fatalf("rejected acknowledgement = %v, %v", applied, err)
	}
	var saved *control.Request
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Controls().Get(ctx, "control-1")
		saved = item
		return err
	}); err != nil {
		t.Fatalf("load control: %v", err)
	}
	if saved.Status != control.StatusRejected || saved.RejectionCode != "INVALID_TARGET" {
		t.Fatalf("saved control = %+v", saved)
	}
	if fx.terminator.calls != 0 {
		t.Fatalf("CANCEL rejection must not terminate run, calls = %d", fx.terminator.calls)
	}
}

func TestHandlePauseRejectionFailsRunClosed(t *testing.T) {
	fx := newControlServiceFixtureWith(t, "PAUSE", nil)
	applied, err := fx.service.HandleAcknowledgement(context.Background(), AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "REJECTED", RejectionCode: "UNAVAILABLE",
	})
	if err != nil || !applied {
		t.Fatalf("rejected pause = %v, %v", applied, err)
	}
	if fx.terminator.calls != 1 || fx.terminator.code != "CONTROL_REJECTED" || fx.terminator.runID != "run-1" {
		t.Fatalf("terminator = %+v", fx.terminator)
	}
}

func TestHandleResumeFailureFailsRunClosed(t *testing.T) {
	fx := newControlServiceFixtureWith(t, "RESUME", nil)
	applied, err := fx.service.HandleResult(context.Background(), ResultInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "FAILED", Message: "resume failed",
	})
	if err != nil || !applied {
		t.Fatalf("failed resume = %v, %v", applied, err)
	}
	if fx.terminator.calls != 1 || fx.terminator.code != "CONTROL_FAILED" {
		t.Fatalf("terminator = %+v", fx.terminator)
	}
}

func TestExpireStalePauseControlFailsRunClosed(t *testing.T) {
	deadline := time.Now().UTC().Add(-time.Second)
	fx := newControlServiceFixtureWith(t, "PAUSE", &deadline)
	expired, err := fx.service.ExpireStaleControls(context.Background(), 10)
	if err != nil || expired != 1 {
		t.Fatalf("ExpireStaleControls() = %d, %v", expired, err)
	}
	if fx.terminator.calls != 1 || fx.terminator.code != "CONTROL_EXPIRED" {
		t.Fatalf("terminator = %+v", fx.terminator)
	}
	var saved *control.Request
	if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Controls().Get(ctx, "control-1")
		saved = item
		return err
	}); err != nil {
		t.Fatalf("load control: %v", err)
	}
	if saved.Status != control.StatusExpired || saved.CompletedAt == nil {
		t.Fatalf("saved control = %+v", saved)
	}
}
