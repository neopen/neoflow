// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package executionapp

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	schedulerapp "github.com/neopen/neoflow/internal/application/scheduler"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
)

const executionDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: execution-check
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

type fixture struct {
	store      *memory.Store
	workflowID string
	run        workflowapp.RunView
	service    *Service
	scheduler  *schedulerapp.Service
}

func newExecutionFixture(t *testing.T) *fixture {
	t.Helper()
	store := memory.NewStore()
	wfService, err := workflowapp.NewService(store, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	created, err := wfService.Create(context.Background(), workflowapp.CreateInput{
		TenantID: "tenant-1", Document: []byte(executionDocument),
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	run, err := wfService.StartRun(context.Background(), "tenant-1", created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}

	now := time.Now().UTC()
	instance, err := registry.Register(registry.RegisterParams{
		WorkerInstanceID: "worker-instance-1", NeoTaskInstanceID: "neotask-1", WorkerID: "worker-1",
		RuntimeVersion: "1.4.0", RegistrationID: "registration-1", RegistrationHash: "hash",
		Advertisements: json.RawMessage(`[{
			"advertisement_id": "ad-1",
			"worker_id": "worker-1",
			"worker_instance_id": "worker-instance-1",
			"agent_id": "agent-noop",
			"agent_version": "1.0.0",
			"advertisement_version": 1,
			"capabilities": [{"capability_type": "noop", "capability_version": "1.0.0"}],
			"reported_at": "2026-12-03T00:00:00Z"
		}]`),
		RegisteredAt: now, ExpiresAt: now.Add(time.Hour), Now: now,
	})
	if err != nil {
		t.Fatalf("registry.Register() error = %v", err)
	}
	if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 1, registry.StatusReady, now, now); err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workers().Create(ctx, instance)
	}); err != nil {
		t.Fatalf("create worker error = %v", err)
	}

	service, err := NewService(store, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	scheduler, err := schedulerapp.NewService(store, idgen.UUIDv7{}, clock.System{}, "0.1.0", schedulerapp.DefaultOptions())
	if err != nil {
		t.Fatalf("scheduler NewService() error = %v", err)
	}
	return &fixture{store: store, workflowID: created.ID, run: run, service: service, scheduler: scheduler}
}

func (f *fixture) activeAssignment(t *testing.T, nodeID string) *assignment.Assignment {
	t.Helper()
	view, err := f.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	var executionID string
	for _, node := range view.Nodes {
		if node.NodeID == nodeID {
			executionID = node.ID
			break
		}
	}
	if executionID == "" {
		t.Fatalf("node %s not found", nodeID)
	}
	var record *assignment.Assignment
	if err := f.store.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		item, err := store.Assignments().GetActiveByNodeExecution(ctx, executionID)
		if err != nil {
			return err
		}
		record = item
		return nil
	}); err != nil {
		t.Fatalf("load assignment for node %s: %v", nodeID, err)
	}
	return record
}

func (f *fixture) serviceView(t *testing.T) (workflowapp.RunView, error) {
	t.Helper()
	return workflowView(context.Background(), f.store, f.workflowID, f.run.Run.ID)
}

func workflowView(ctx context.Context, store ports.Transactor, workflowID, runID string) (workflowapp.RunView, error) {
	var view workflowapp.RunView
	err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		run, err := tx.Runs().Get(ctx, "tenant-1", workflowID, runID)
		if err != nil {
			return err
		}
		nodes, err := tx.Nodes().ListByRun(ctx, runID)
		if err != nil {
			return err
		}
		view = workflowapp.RunView{Run: run, Nodes: nodes}
		return nil
	})
	return view, err
}

func TestSuccessAdvancesDAG(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()

	if assigned, err := fx.scheduler.DispatchOnce(ctx); err != nil || assigned != 1 {
		t.Fatalf("DispatchOnce() = %d, %v", assigned, err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || applied {
		t.Fatalf("duplicate acknowledgement = %v, %v", applied, err)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	}); err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}

	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Nodes[0].State != execution.NodeSucceeded || view.Nodes[1].State != execution.NodeReady {
		t.Fatalf("unexpected nodes: %+v, %+v", view.Nodes[0], view.Nodes[1])
	}

	if assigned, err := fx.scheduler.DispatchOnce(ctx); err != nil || assigned != 1 {
		t.Fatalf("second DispatchOnce() = %d, %v", assigned, err)
	}
	taskB := fx.activeAssignment(t, "b")
	if _, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskB.ID, WorkerInstanceID: taskB.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskB.FencingToken,
	}); err != nil {
		t.Fatalf("ack b error = %v", err)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskB.ExecutionID, TaskID: taskB.TaskID, ResultStatus: string(execution.NodeSucceeded),
	}); err != nil || !applied {
		t.Fatalf("result b = %v, %v", applied, err)
	}

	view, err = fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Run.State != execution.RunSucceeded || view.Run.FinishedAt == nil {
		t.Fatalf("run = %+v", view.Run)
	}

	var status workflow.Status
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Workflows().Get(ctx, "tenant-1", fx.workflowID)
		if err != nil {
			return err
		}
		status = item.Status
		return nil
	}); err != nil {
		t.Fatalf("load workflow error = %v", err)
	}
	if status != workflow.StatusSucceeded {
		t.Fatalf("workflow status = %s", status)
	}

	duplicate, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskB.ExecutionID, TaskID: taskB.TaskID, ResultStatus: string(execution.NodeSucceeded),
	})
	if err != nil {
		t.Fatalf("duplicate result error = %v", err)
	}
	if duplicate {
		t.Fatal("duplicate result must be ignored")
	}
}

func TestStaleFencingResultIgnored(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if _, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil {
		t.Fatalf("ack error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		node, err := store.Nodes().Get(ctx, taskA.NodeExecutionID)
		if err != nil {
			return err
		}
		expected := node.Revision
		node.FencingToken += 10
		return store.Nodes().Update(ctx, node, expected)
	}); err != nil {
		t.Fatalf("advance node fencing token: %v", err)
	}

	applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	})
	if err != nil {
		t.Fatalf("HandleResult() error = %v", err)
	}
	if applied {
		t.Fatal("result with stale fencing token must be ignored")
	}
}

func TestFailedResultFailsRun(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if _, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil {
		t.Fatalf("ack error = %v", err)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeFailed),
	}); err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}

	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Run.State != execution.RunFailed {
		t.Fatalf("run state = %s", view.Run.State)
	}
	for _, node := range view.Nodes {
		if node.State != execution.NodeFailed && node.State != execution.NodeCancelled {
			t.Errorf("node %s state = %s", node.NodeID, node.State)
		}
	}
	var status workflow.Status
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Workflows().Get(ctx, "tenant-1", fx.workflowID)
		if err != nil {
			return err
		}
		status = item.Status
		return nil
	}); err != nil {
		t.Fatalf("load workflow error = %v", err)
	}
	if status != workflow.StatusFailed {
		t.Fatalf("workflow status = %s", status)
	}
}
