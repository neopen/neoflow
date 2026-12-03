// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
)

const runIntegrationDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: run-check
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
    - id: b
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: b
    - from: b
      to: END
`

func TestWorkflowRunLifecycleIntegration(t *testing.T) {
	dsn := integrationDSN(t)
	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 4, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	service, err := workflowapp.NewService(NewTransactor(pool), idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	tenantID := uuid.NewString()
	created, err := service.Create(ctx, workflowapp.CreateInput{TenantID: tenantID, Document: []byte(runIntegrationDocument)})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM workflow_runs WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM node_dependencies WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_nodes WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_versions WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	started, err := service.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}
	if started.Run.State != execution.RunRunning {
		t.Fatalf("run state = %s, want RUNNING", started.Run.State)
	}
	if len(started.Nodes) != 2 {
		t.Fatalf("nodes = %d, want 2", len(started.Nodes))
	}
	if started.Nodes[0].State != execution.NodeReady || started.Nodes[1].State != execution.NodePending {
		t.Fatalf("unexpected node states: %+v, %+v", started.Nodes[0], started.Nodes[1])
	}

	again, err := service.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("second StartRun() error = %v", err)
	}
	if again.Run.ID != started.Run.ID {
		t.Fatalf("run id = %s, want %s", again.Run.ID, started.Run.ID)
	}

	view, err := service.GetRun(ctx, tenantID, created.ID, started.Run.ID)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Run.ID != started.Run.ID || len(view.Nodes) != 2 {
		t.Fatalf("unexpected view: %+v", view)
	}

	runs, err := service.ListRuns(ctx, tenantID, created.ID, 10)
	if err != nil {
		t.Fatalf("ListRuns() error = %v", err)
	}
	if len(runs) != 1 || runs[0].ID != started.Run.ID {
		t.Fatalf("unexpected runs: %+v", runs)
	}

	cancelled, err := service.CancelRun(ctx, tenantID, created.ID, started.Run.ID)
	if err != nil {
		t.Fatalf("CancelRun() error = %v", err)
	}
	if cancelled.Run.State != execution.RunCancelled || cancelled.Run.FinishedAt == nil {
		t.Fatalf("unexpected cancelled run: %+v", cancelled.Run)
	}
	for _, node := range cancelled.Nodes {
		if node.State != execution.NodeCancelled {
			t.Errorf("node %s state = %s, want CANCELLED", node.NodeID, node.State)
		}
	}

	reloaded, err := service.Get(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if reloaded.Status != workflow.StatusCancelled {
		t.Fatalf("workflow status = %s, want CANCELLED", reloaded.Status)
	}

	secondCancel, err := service.CancelRun(ctx, tenantID, created.ID, started.Run.ID)
	if err != nil {
		t.Fatalf("second CancelRun() error = %v", err)
	}
	if secondCancel.Run.State != execution.RunCancelled {
		t.Fatalf("second cancel state = %s", secondCancel.Run.State)
	}
}
