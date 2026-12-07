// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/neopen/neoflow/internal/application/ports"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	controldomain "github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
)

func TestControlRepositoryIntegration(t *testing.T) {
	dsn := integrationDSN(t)
	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	transactor := NewTransactor(pool)
	workflowService, err := workflowapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	tenantID := uuid.NewString()
	created, err := workflowService.Create(ctx, workflowapp.CreateInput{
		TenantID: tenantID,
		Document: []byte(fmt.Sprintf(schedulerIntegrationDocument, "noop", "agent-control")),
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	run, err := workflowService.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM workflow_runs WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM node_dependencies WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_nodes WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_versions WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	controlID := uuid.NewString()
	now := time.Now().UTC()
	deadline := now.Add(time.Minute)
	record, err := controldomain.New(controldomain.NewParams{
		ID: controlID, TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		AssignmentID: uuid.NewString(), ExecutionID: uuid.NewString(), CommandType: "CANCEL",
		FencingToken: 1, RequestedAt: now, ApplyDeadlineAt: &deadline,
	})
	if err != nil {
		t.Fatalf("control.New() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Controls().Create(ctx, record)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	var loaded *controldomain.Request
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Controls().Get(ctx, controlID)
		loaded = item
		return err
	}); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.Status != controldomain.StatusPending || loaded.CompletedAt != nil ||
		loaded.ApplyDeadlineAt == nil || loaded.ApplyDeadlineAt.Sub(deadline).Abs() > time.Millisecond {
		t.Fatalf("loaded control = %+v", loaded)
	}

	expected := loaded.Revision
	if err := loaded.Accept(time.Now().UTC()); err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Controls().Update(ctx, loaded, expected)
	}); err != nil {
		t.Fatalf("Update() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Controls().ListByRun(ctx, run.Run.ID)
		if err != nil {
			return err
		}
		if len(items) != 1 || items[0].Status != controldomain.StatusAccepted {
			t.Fatalf("ListByRun() = %+v", items)
		}
		return nil
	}); err != nil {
		t.Fatalf("ListByRun() error = %v", err)
	}

	overdueDeadline := now.Add(-time.Second)
	overdue, err := controldomain.New(controldomain.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		AssignmentID: uuid.NewString(), ExecutionID: uuid.NewString(), CommandType: "PAUSE",
		FencingToken: 2, RequestedAt: now.Add(-time.Minute), ApplyDeadlineAt: &overdueDeadline,
	})
	if err != nil {
		t.Fatalf("overdue control.New() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Controls().Create(ctx, overdue)
	}); err != nil {
		t.Fatalf("create overdue control: %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Controls().ListOverdue(ctx, now, 10)
		if err != nil {
			return err
		}
		if len(items) != 1 || items[0].ID != overdue.ID {
			t.Fatalf("ListOverdue() = %+v", items)
		}
		return nil
	}); err != nil {
		t.Fatalf("ListOverdue() error = %v", err)
	}
}
