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

func newControlServiceFixture(t *testing.T) (*Service, ports.Transactor) {
	t.Helper()
	store := memory.NewStore()
	record, err := control.New(control.NewParams{
		ID: "control-1", TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		AssignmentID: "assignment-1", ExecutionID: "exec-1", CommandType: "CANCEL",
		FencingToken: 1, RequestedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("control.New() error = %v", err)
	}
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Controls().Create(ctx, record)
	}); err != nil {
		t.Fatalf("create control: %v", err)
	}
	service, err := NewService(store, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	return service, store
}

func TestHandleControlAcknowledgementAndResult(t *testing.T) {
	service, store := newControlServiceFixture(t)
	ctx := context.Background()

	applied, err := service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "ACCEPTED",
	})
	if err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	if applied, err := service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "ACCEPTED",
	}); err != nil || applied {
		t.Fatalf("duplicate acknowledgement = %v, %v", applied, err)
	}

	applied, err = service.HandleResult(ctx, ResultInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "COMPLETED", Message: "worker stopped",
	})
	if err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}
	if applied, err := service.HandleResult(ctx, ResultInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "COMPLETED",
	}); err != nil || applied {
		t.Fatalf("duplicate result = %v, %v", applied, err)
	}

	var saved *control.Request
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Controls().Get(ctx, "control-1")
		saved = item
		return err
	}); err != nil {
		t.Fatalf("load control: %v", err)
	}
	if saved.Status != control.StatusCompleted || saved.ResultMessage != "worker stopped" || saved.CompletedAt == nil {
		t.Fatalf("saved control = %+v", saved)
	}
}

func TestHandleControlRejectionAndStaleSubject(t *testing.T) {
	service, store := newControlServiceFixture(t)
	ctx := context.Background()

	if applied, err := service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "other-execution", Status: "ACCEPTED",
	}); err != nil || applied {
		t.Fatalf("stale subject acknowledgement = %v, %v", applied, err)
	}
	if applied, err := service.HandleAcknowledgement(ctx, AcknowledgementInput{
		ControlID: "control-1", SubjectID: "exec-1", Status: "REJECTED", RejectionCode: "INVALID_TARGET",
	}); err != nil || !applied {
		t.Fatalf("rejected acknowledgement = %v, %v", applied, err)
	}
	var saved *control.Request
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Controls().Get(ctx, "control-1")
		saved = item
		return err
	}); err != nil {
		t.Fatalf("load control: %v", err)
	}
	if saved.Status != control.StatusRejected || saved.RejectionCode != "INVALID_TARGET" {
		t.Fatalf("saved control = %+v", saved)
	}
}
