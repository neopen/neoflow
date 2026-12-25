// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package executionapp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	controlapp "github.com/neopen/neoflow/internal/application/control"
	"github.com/neopen/neoflow/internal/application/ports"
	schedulerapp "github.com/neopen/neoflow/internal/application/scheduler"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/contracts"
	"github.com/neopen/neoflow/internal/domain/assignment"
	controldomain "github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/domain/execution"
	domainrecovery "github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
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
	workflow   *workflowapp.Service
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
			"replay_safety": "SAFE",
			"reported_at": "2026-12-03T00:00:00Z"
		}]`),
		RegisteredAt: now, ExpiresAt: now.Add(time.Hour), Now: now,
	})
	if err != nil {
		t.Fatalf("registry.Register() error = %v", err)
	}
	if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 1, registry.StatusReady, registry.HeartbeatLoad{}, now, now); err != nil {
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
	return &fixture{store: store, workflowID: created.ID, run: run, service: service, scheduler: scheduler, workflow: wfService}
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

func sandboxPolicy() *sandbox.Policy {
	return &sandbox.Policy{
		IsolationLevel: sandbox.IsolationContainer,
		Network:        sandbox.NetworkPolicy{Mode: sandbox.NetworkDenyAll},
		FileSystem:     sandbox.FileSystemPolicy{Mode: sandbox.FileSystemReadOnlyInputs},
		Secrets:        sandbox.SecretsPolicy{Mode: sandbox.SecretsNone},
		ResourceLimits: &sandbox.ResourceLimits{CPUMillicores: int64Ptr(1000)},
	}
}

func int64Ptr(value int64) *int64 { return &value }

func (f *fixture) markSandboxed(t *testing.T, record *assignment.Assignment, policy *sandbox.Policy) {
	t.Helper()
	ctx := context.Background()
	if err := f.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
		if err != nil {
			return err
		}
		node.ExecutionTrust = sandbox.Untrusted
		node.SandboxPolicy = policy
		if err := store.Nodes().Update(ctx, node, node.Revision); err != nil {
			return err
		}
		current, err := store.Assignments().Get(ctx, record.ID)
		if err != nil {
			return err
		}
		current.ExecutionTrust = sandbox.Untrusted
		current.SandboxPolicy = policy
		return store.Assignments().Update(ctx, current, current.Revision)
	}); err != nil {
		t.Fatalf("mark assignment sandboxed: %v", err)
	}
}

func TestSandboxSuccessRequiresAttestation(t *testing.T) {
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
	fx.markSandboxed(t, taskA, sandboxPolicy())

	applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	})
	if err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Run.State != execution.RunFailed {
		t.Fatalf("run state = %s, want FAILED", view.Run.State)
	}
}

func TestSandboxSuccessAcceptsMatchingAttestation(t *testing.T) {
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
	policy := sandboxPolicy()
	fx.markSandboxed(t, taskA, policy)
	digest, err := sandbox.PolicyDigest(*policy)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	attestation := &sandbox.Attestation{
		IsolationLevel: sandbox.IsolationContainer,
		NetworkMode:    sandbox.NetworkDenyAll,
		FileSystemMode: sandbox.FileSystemReadOnlyInputs,
		SecretsMode:    sandbox.SecretsNone,
		PolicyDigest:   digest,
	}
	applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID,
		ResultStatus: string(execution.NodeSucceeded), SandboxAttestation: attestation,
	})
	if err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Nodes[0].State != execution.NodeSucceeded {
		t.Fatalf("node a state = %s, want SUCCEEDED", view.Nodes[0].State)
	}
}

func TestSandboxDowngradeFailsRun(t *testing.T) {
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
	policy := sandboxPolicy()
	fx.markSandboxed(t, taskA, policy)
	digest, err := sandbox.PolicyDigest(*policy)
	if err != nil {
		t.Fatalf("PolicyDigest() error = %v", err)
	}
	applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID,
		ResultStatus: string(execution.NodeSucceeded),
		SandboxAttestation: &sandbox.Attestation{
			IsolationLevel: sandbox.IsolationProcess,
			NetworkMode:    sandbox.NetworkDenyAll,
			FileSystemMode: sandbox.FileSystemReadOnlyInputs,
			SecretsMode:    sandbox.SecretsNone,
			PolicyDigest:   digest,
		},
	})
	if err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Run.State != execution.RunFailed {
		t.Fatalf("run state = %s, want FAILED", view.Run.State)
	}
	if view.Nodes[0].State != execution.NodeFailed {
		t.Fatalf("node a state = %s, want FAILED", view.Nodes[0].State)
	}
}

func TestExpirePendingAssignmentRequiresNewDispatch(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	past := time.Now().UTC().Add(-time.Minute)
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, taskA.ID)
		if err != nil {
			return err
		}
		record.AcceptDeadlineAt = past
		return store.Assignments().Update(ctx, record, record.Revision)
	}); err != nil {
		t.Fatalf("expire fixture update: %v", err)
	}

	expired, err := fx.service.ExpirePendingAssignments(ctx, 10)
	if err != nil || expired != 1 {
		t.Fatalf("ExpirePendingAssignments() = %d, %v", expired, err)
	}
	var expiredRecord *assignment.Assignment
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Assignments().Get(ctx, taskA.ID)
		expiredRecord = item
		return err
	}); err != nil {
		t.Fatalf("load expired assignment: %v", err)
	}
	if expiredRecord.Status != assignment.StatusExpired || expiredRecord.Lease.Status != assignment.LeaseExpired {
		t.Fatalf("expired assignment = %+v", expiredRecord)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Nodes[0].State != execution.NodeReady {
		t.Fatalf("node a state = %s, want READY", view.Nodes[0].State)
	}

	if late, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || late {
		t.Fatalf("late acknowledgement = %v, %v", late, err)
	}

	if assigned, err := fx.scheduler.DispatchOnce(ctx); err != nil || assigned != 1 {
		t.Fatalf("redispatch = %d, %v", assigned, err)
	}
	retryAssignment := fx.activeAssignment(t, "a")
	if retryAssignment.ID == taskA.ID || retryAssignment.FencingToken <= taskA.FencingToken {
		t.Fatalf("retry assignment = %+v, previous = %+v", retryAssignment, taskA)
	}
}

func TestExpireStaleLeaseRequeuesRetryableNode(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()

	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		nodes, err := store.Nodes().ListByRun(ctx, fx.run.Run.ID)
		if err != nil {
			return err
		}
		for _, node := range nodes {
			if node.NodeID != "a" {
				continue
			}
			expected := node.Revision
			node.MaxAttempts = 2
			return store.Nodes().Update(ctx, node, expected)
		}
		return nil
	}); err != nil {
		t.Fatalf("set max attempts: %v", err)
	}

	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	expireAcceptedLease(t, fx, taskA.ID)

	expired, err := fx.service.ExpireStaleLeases(ctx, 10)
	if err != nil || expired != 1 {
		t.Fatalf("ExpireStaleLeases() = %d, %v", expired, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if view.Run.State != execution.RunRunning || view.Nodes[0].State != execution.NodeReady {
		t.Fatalf("run/node = %s/%s, want RUNNING/READY", view.Run.State, view.Nodes[0].State)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	}); err != nil || applied {
		t.Fatalf("stale lease result = %v, %v; want ignored", applied, err)
	}
	if assigned, err := fx.scheduler.DispatchOnce(ctx); err != nil || assigned != 1 {
		t.Fatalf("redispatch = %d, %v", assigned, err)
	}
	retryAssignment := fx.activeAssignment(t, "a")
	if retryAssignment.ID == taskA.ID || retryAssignment.FencingToken <= taskA.FencingToken {
		t.Fatalf("retry assignment = %+v, previous = %+v", retryAssignment, taskA)
	}
}

func TestExpireStaleLeaseKeepsNodeForOpenManualRecovery(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		nodes, err := store.Nodes().ListByRun(ctx, fx.run.Run.ID)
		if err != nil {
			return err
		}
		for _, node := range nodes {
			if node.NodeID != "a" {
				continue
			}
			expected := node.Revision
			node.MaxAttempts = 2
			return store.Nodes().Update(ctx, node, expected)
		}
		return nil
	}); err != nil {
		t.Fatalf("set max attempts: %v", err)
	}
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	now := time.Now().UTC()
	manual, err := domainrecovery.NewRecord(domainrecovery.NewRecordParams{
		ID: "recovery-manual", RequestID: "request-manual", DecisionID: "decision-manual",
		TenantID: "tenant-1", WorkflowID: fx.workflowID, RunID: fx.run.Run.ID,
		ExecutionID: taskA.ExecutionID, NodeExecutionID: taskA.NodeExecutionID,
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Reason: "LEASE_EXPIRED", Message: "manual review required",
		Decision: domainrecovery.DecisionManual, Status: domainrecovery.RecordInProgress,
		ReplaySafety: registry.ReplaySafe, PreviousFencingToken: taskA.FencingToken,
		CreatedAt: now, DecidedAt: &now,
	})
	if err != nil {
		t.Fatalf("NewRecord() error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Recoveries().Create(ctx, manual)
	}); err != nil {
		t.Fatalf("create manual recovery: %v", err)
	}
	expireAcceptedLease(t, fx, taskA.ID)

	expired, err := fx.service.ExpireStaleLeases(ctx, 10)
	if err != nil || expired != 1 {
		t.Fatalf("ExpireStaleLeases() = %d, %v", expired, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if view.Run.State != execution.RunRunning || view.Nodes[0].State != execution.NodeRunning {
		t.Fatalf("run/node = %s/%s, want RUNNING/RUNNING", view.Run.State, view.Nodes[0].State)
	}
	var status assignment.Status
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, taskA.ID)
		if err != nil {
			return err
		}
		status = record.Status
		return nil
	}); err != nil {
		t.Fatalf("load assignment: %v", err)
	}
	if status != assignment.StatusExpired {
		t.Fatalf("assignment status = %s, want EXPIRED", status)
	}
}

func TestExpireStaleLeaseDoesNotReplayUnsafeAgent(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		nodes, err := store.Nodes().ListByRun(ctx, fx.run.Run.ID)
		if err != nil {
			return err
		}
		for _, node := range nodes {
			if node.NodeID != "a" {
				continue
			}
			expected := node.Revision
			node.MaxAttempts = 2
			return store.Nodes().Update(ctx, node, expected)
		}
		return nil
	}); err != nil {
		t.Fatalf("set max attempts: %v", err)
	}
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		worker, err := store.Workers().Get(ctx, taskA.WorkerInstanceID)
		if err != nil {
			return err
		}
		expected := worker.Revision
		worker.Advertisements = json.RawMessage(`[{
			"advertisement_id": "ad-1",
			"worker_id": "worker-1",
			"worker_instance_id": "worker-instance-1",
			"agent_id": "agent-noop",
			"agent_version": "1.0.0",
			"advertisement_version": 2,
			"capabilities": [{"capability_type": "noop", "capability_version": "1.0.0"}],
			"replay_safety": "UNSAFE",
			"reported_at": "2026-12-03T00:00:00Z"
		}]`)
		return store.Workers().Update(ctx, worker, expected)
	}); err != nil {
		t.Fatalf("update worker advertisement: %v", err)
	}
	expireAcceptedLease(t, fx, taskA.ID)

	expired, err := fx.service.ExpireStaleLeases(ctx, 10)
	if err != nil || expired != 1 {
		t.Fatalf("ExpireStaleLeases() = %d, %v", expired, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if view.Run.State != execution.RunFailed || view.Nodes[0].State != execution.NodeFailed {
		t.Fatalf("run/node = %s/%s, want FAILED/FAILED", view.Run.State, view.Nodes[0].State)
	}
}

func TestExpireStaleLeaseFailsRunWhenAttemptsExhausted(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	expireAcceptedLease(t, fx, taskA.ID)

	expired, err := fx.service.ExpireStaleLeases(ctx, 10)
	if err != nil || expired != 1 {
		t.Fatalf("ExpireStaleLeases() = %d, %v", expired, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if view.Run.State != execution.RunFailed {
		t.Fatalf("run state = %s, want FAILED", view.Run.State)
	}
	if view.Nodes[0].State != execution.NodeFailed {
		t.Fatalf("node a state = %s, want FAILED", view.Nodes[0].State)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	}); err != nil || applied {
		t.Fatalf("stale lease result = %v, %v; want ignored", applied, err)
	}
}

func TestExpireTimedOutNodeFailsRun(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	node := view.Nodes[0]
	if node.StartedAt == nil {
		t.Fatalf("node started_at = nil")
	}
	started := time.Now().UTC().Add(-time.Minute)
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		current, err := store.Nodes().Get(ctx, node.ID)
		if err != nil {
			return err
		}
		expected := current.Revision
		current.Timeout = time.Second
		current.StartedAt = &started
		return store.Nodes().Update(ctx, current, expected)
	}); err != nil {
		t.Fatalf("timeout fixture update: %v", err)
	}

	timedOut, err := fx.service.ExpireTimedOutNodes(ctx, 10)
	if err != nil || timedOut != 1 {
		t.Fatalf("ExpireTimedOutNodes() = %d, %v", timedOut, err)
	}
	view, err = fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if view.Nodes[0].State != execution.NodeTimedOut {
		t.Fatalf("node a state = %s, want TIMED_OUT", view.Nodes[0].State)
	}
	if view.Run.State != execution.RunFailed {
		t.Fatalf("run state = %s, want FAILED", view.Run.State)
	}
	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	}); err != nil || applied {
		t.Fatalf("late result = %v, %v; want ignored", applied, err)
	}
	var found bool
	for _, message := range fx.store.OutboxMessages() {
		if message.Type != EventWorkflowFailed {
			continue
		}
		var payload struct {
			RejectionCode string `json:"rejection_code"`
		}
		if err := json.Unmarshal(message.Payload, &payload); err != nil {
			t.Fatalf("decode workflow event: %v", err)
		}
		if payload.RejectionCode == "EXECUTION_TIMEOUT" {
			found = true
		}
	}
	if !found {
		t.Fatal("expected EXECUTION_TIMEOUT workflow failure event")
	}
}

func expireAcceptedLease(t *testing.T, fx *fixture, assignmentID string) {
	t.Helper()
	past := time.Now().UTC().Add(-time.Minute)
	if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, assignmentID)
		if err != nil {
			return err
		}
		expected := record.Revision
		record.Lease.ExpiresAt = past
		return store.Assignments().Update(ctx, record, expected)
	}); err != nil {
		t.Fatalf("expire lease fixture update: %v", err)
	}
}

func TestCancelRunDispatchesControlRequest(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	if _, err := fx.workflow.CancelRun(ctx, "tenant-1", fx.workflowID, fx.run.Run.ID); err != nil {
		t.Fatalf("CancelRun() error = %v", err)
	}

	var control *ports.OutboxMessage
	for _, message := range fx.store.OutboxMessages() {
		if message.Type == protocol.TypeExecutionCancel {
			selected := message
			control = &selected
			break
		}
	}
	if control == nil {
		t.Fatal("cancel control message was not written to outbox")
	}
	if control.Topic != protocol.TopicExecutionControlPrefix+taskA.WorkerInstanceID {
		t.Fatalf("control topic = %q", control.Topic)
	}
	var payload struct {
		ControlID       string `json:"control_id"`
		ContractVersion string `json:"contract_version"`
		CommandType     string `json:"command_type"`
		AssignmentID    string `json:"assignment_id"`
		FencingToken    int64  `json:"fencing_token"`
		Target          struct {
			SubjectType string `json:"subject_type"`
			SubjectID   string `json:"subject_id"`
			ExecutionID string `json:"execution_id"`
		} `json:"target"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	if err := json.Unmarshal(control.Payload, &payload); err != nil {
		t.Fatalf("decode control request: %v", err)
	}
	if payload.ControlID == "" || payload.ControlID != control.ID {
		t.Fatalf("control id = %q, message id = %q", payload.ControlID, control.ID)
	}
	if payload.ContractVersion != "0.4.0" || payload.CommandType != "CANCEL" {
		t.Fatalf("control payload = %+v", payload)
	}
	if payload.AssignmentID != taskA.ID || payload.FencingToken != taskA.FencingToken {
		t.Fatalf("control assignment = %q token %d, want %q/%d",
			payload.AssignmentID, payload.FencingToken, taskA.ID, taskA.FencingToken)
	}
	if payload.Target.SubjectType != "EXECUTION" || payload.Target.SubjectID != taskA.ExecutionID ||
		payload.Target.ExecutionID != taskA.ExecutionID {
		t.Fatalf("control target = %+v", payload.Target)
	}
	if payload.IdempotencyKey == "" {
		t.Fatal("control idempotency key must not be empty")
	}

	var controlRecord *controldomain.Request
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Controls().Get(ctx, payload.ControlID)
		controlRecord = item
		return err
	}); err != nil {
		t.Fatalf("load control record: %v", err)
	}
	if controlRecord.Status != controldomain.StatusPending || controlRecord.AssignmentID != taskA.ID {
		t.Fatalf("control record = %+v", controlRecord)
	}
}

func TestPauseAndResumeRunControlClosure(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}

	paused, err := fx.workflow.PauseRun(ctx, "tenant-1", fx.workflowID, fx.run.Run.ID)
	if err != nil {
		t.Fatalf("PauseRun() error = %v", err)
	}
	if paused.Run.State != execution.RunPausing {
		t.Fatalf("paused run state = %s, want PAUSING", paused.Run.State)
	}
	pauseControl := latestControl(t, fx, "PAUSE")
	if pauseControl.Status != controldomain.StatusPending {
		t.Fatalf("pause control = %+v", pauseControl)
	}

	controlService, err := controlapp.NewService(fx.store, clock.System{}, fx.service)
	if err != nil {
		t.Fatalf("control NewService() error = %v", err)
	}
	if applied, err := controlService.HandleAcknowledgement(ctx, controlapp.AcknowledgementInput{
		ControlID: pauseControl.ID, SubjectID: taskA.ExecutionID, Status: "ACCEPTED",
	}); err != nil || !applied {
		t.Fatalf("pause ack = %v, %v", applied, err)
	}
	if applied, err := controlService.HandleResult(ctx, controlapp.ResultInput{
		ControlID: pauseControl.ID, SubjectID: taskA.ExecutionID, Status: "COMPLETED",
	}); err != nil || !applied {
		t.Fatalf("pause result = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if view.Run.State != execution.RunPaused {
		t.Fatalf("run state = %s, want PAUSED", view.Run.State)
	}
	workflowItem, err := fx.workflow.Get(ctx, "tenant-1", fx.workflowID)
	if err != nil {
		t.Fatalf("workflow Get() error = %v", err)
	}
	if workflowItem.Status != workflow.StatusPaused {
		t.Fatalf("workflow status = %s, want PAUSED", workflowItem.Status)
	}

	oldStart := time.Now().UTC().Add(-5 * time.Minute)
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		current, err := store.Nodes().Get(ctx, view.Nodes[0].ID)
		if err != nil {
			return err
		}
		expected := current.Revision
		current.StartedAt = &oldStart
		return store.Nodes().Update(ctx, current, expected)
	}); err != nil {
		t.Fatalf("pause timeout fixture update: %v", err)
	}

	resumed, err := fx.workflow.ResumeRun(ctx, "tenant-1", fx.workflowID, fx.run.Run.ID)
	if err != nil {
		t.Fatalf("ResumeRun() error = %v", err)
	}
	if resumed.Run.State != execution.RunRunning {
		t.Fatalf("resumed run state = %s, want RUNNING", resumed.Run.State)
	}
	resumedView, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("serviceView() error = %v", err)
	}
	if resumedView.Nodes[0].StartedAt == nil || !resumedView.Nodes[0].StartedAt.After(oldStart) {
		t.Fatalf("resumed started_at = %v, want after %v", resumedView.Nodes[0].StartedAt, oldStart)
	}
	resumeControl := latestControl(t, fx, "RESUME")
	if resumeControl.Status != controldomain.StatusPending {
		t.Fatalf("resume control = %+v", resumeControl)
	}
}

func TestLeaseRenewalExtendsAndReplays(t *testing.T) {
	fx := newExecutionFixture(t)
	fx.service = fx.service.WithRenewalTTL(10 * time.Minute)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}

	now := time.Now().UTC()
	input := RenewalInput{
		RenewalID: "renewal-1", LeaseID: taskA.Lease.ID, AssignmentID: taskA.ID,
		FencingToken: taskA.FencingToken, WorkerInstanceID: taskA.WorkerInstanceID,
		NeoTaskInstanceID: taskA.NeoTaskInstanceID, RequestedAt: now,
		RequestedExpiresAt: now.Add(6 * time.Minute),
	}
	result, err := fx.service.HandleLeaseRenewal(ctx, input)
	if err != nil {
		t.Fatalf("HandleLeaseRenewal() error = %v", err)
	}
	if !result.Applied || result.Status != assignment.RenewalAccepted {
		t.Fatalf("result = %+v", result)
	}
	renewedAssignment := loadAssignment(t, fx.store, taskA.ID)
	if renewedAssignment.Lease.RenewCount != 1 || !renewedAssignment.Lease.ExpiresAt.After(taskA.Lease.ExpiresAt) {
		t.Fatalf("renewed assignment lease = %+v", renewedAssignment.Lease)
	}

	responses := outboxLeaseRenewals(t, fx.store)
	if len(responses) != 1 || responses[0]["lease_id"] != taskA.Lease.ID {
		t.Fatalf("responses = %+v", responses)
	}

	duplicate, err := fx.service.HandleLeaseRenewal(ctx, input)
	if err != nil || duplicate.Applied || duplicate.Status != assignment.RenewalAccepted {
		t.Fatalf("duplicate = %+v, %v", duplicate, err)
	}
	if count := loadAssignment(t, fx.store, taskA.ID).Lease.RenewCount; count != 1 {
		t.Fatalf("renew count after duplicate = %d", count)
	}
	if responses := outboxLeaseRenewals(t, fx.store); len(responses) != 2 {
		t.Fatalf("responses after duplicate = %+v", responses)
	}
}

func TestLeaseRenewalRejectsStaleAndExpiredLease(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	now := time.Now().UTC()

	stale := RenewalInput{
		RenewalID: "renewal-stale", LeaseID: taskA.Lease.ID, AssignmentID: taskA.ID,
		FencingToken: taskA.FencingToken + 1, WorkerInstanceID: taskA.WorkerInstanceID,
		RequestedAt: now, RequestedExpiresAt: now.Add(6 * time.Minute),
	}
	result, err := fx.service.HandleLeaseRenewal(ctx, stale)
	if err != nil || result.Status != assignment.RenewalRejected {
		t.Fatalf("stale result = %+v, %v", result, err)
	}
	var errorDocument map[string]any
	if err := json.Unmarshal(result.Response, &errorDocument); err != nil {
		t.Fatalf("decode stale response: %v", err)
	}
	if errorDocument["error_code"] != "FENCING_TOKEN_MISMATCH" {
		t.Fatalf("stale error = %+v", errorDocument)
	}

	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, taskA.ID)
		if err != nil {
			return err
		}
		expected := record.Revision
		record.Lease.ExpiresAt = now.Add(-time.Second)
		return store.Assignments().Update(ctx, record, expected)
	}); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	expired := RenewalInput{
		RenewalID: "renewal-expired", LeaseID: taskA.Lease.ID, AssignmentID: taskA.ID,
		FencingToken: taskA.FencingToken, WorkerInstanceID: taskA.WorkerInstanceID,
		RequestedAt: now, RequestedExpiresAt: now.Add(6 * time.Minute),
	}
	result, err = fx.service.HandleLeaseRenewal(ctx, expired)
	if err != nil || result.Status != assignment.RenewalRejected {
		t.Fatalf("expired result = %+v, %v", result, err)
	}
	if err := json.Unmarshal(result.Response, &errorDocument); err != nil {
		t.Fatalf("decode expired response: %v", err)
	}
	if errorDocument["error_code"] != "LEASE_EXPIRED" {
		t.Fatalf("expired error = %+v", errorDocument)
	}
}

func loadAssignment(t *testing.T, store *memory.Store, assignmentID string) *assignment.Assignment {
	t.Helper()
	var record *assignment.Assignment
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Assignments().Get(ctx, assignmentID)
		record = item
		return err
	}); err != nil {
		t.Fatalf("load assignment: %v", err)
	}
	return record
}

func outboxLeaseRenewals(t *testing.T, store *memory.Store) []map[string]any {
	t.Helper()
	registry := executionContractRegistry(t)
	responses := make([]map[string]any, 0)
	for _, message := range store.OutboxMessages() {
		if message.Type != protocol.TypeLeaseRenewed {
			continue
		}
		if !strings.HasPrefix(message.Topic, protocol.TopicExecutionLeaseRenewPrefix) {
			t.Fatalf("renewal topic = %q", message.Topic)
		}
		var document map[string]any
		if err := json.Unmarshal(message.Payload, &document); err != nil {
			t.Fatalf("decode renewal response: %v", err)
		}
		if registry != nil {
			schemaID := protocol.SchemaLease
			if _, rejected := document["error_code"]; rejected {
				schemaID = protocol.SchemaError
			}
			if err := registry.Validate(schemaID, document); err != nil {
				t.Fatalf("renewal response violates %s: %v", schemaID, err)
			}
		}
		responses = append(responses, document)
	}
	return responses
}

func executionContractRegistry(t *testing.T) *contracts.Registry {
	t.Helper()
	dir := os.Getenv("NEOFLOW_CONTRACTS_DIR")
	if dir == "" {
		dir = filepath.Join("..", "..", "..", "..", "helpenx-community-contracts", "schemas")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Logf("community contracts not available at %s: %v", dir, err)
		return nil
	}
	registry, err := contracts.LoadRegistryWithProfile(dir, "neoflow")
	if err != nil {
		t.Fatalf("LoadRegistryWithProfile() error = %v", err)
	}
	return registry
}

func latestControl(t *testing.T, fx *fixture, command string) *controldomain.Request {
	t.Helper()
	var selected *controldomain.Request
	if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		items, err := store.Controls().ListByRun(ctx, fx.run.Run.ID)
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.CommandType == command {
				selected = item
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("list controls: %v", err)
	}
	if selected == nil {
		t.Fatalf("control %s not found", command)
	}
	return selected
}

func TestFailedExecutionRetriesUntilMaxAttempts(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		node, err := store.Nodes().Get(ctx, taskA.NodeExecutionID)
		if err != nil {
			return err
		}
		node.MaxAttempts = 2
		return store.Nodes().Update(ctx, node, node.Revision)
	}); err != nil {
		t.Fatalf("set max attempts: %v", err)
	}
	if _, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil {
		t.Fatalf("ack error = %v", err)
	}

	if applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeFailed),
	}); err != nil || !applied {
		t.Fatalf("first failure = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Nodes[0].State != execution.NodeReady || view.Run.State != execution.RunRunning {
		t.Fatalf("after retry schedule node = %s run = %s", view.Nodes[0].State, view.Run.State)
	}

	if assigned, err := fx.scheduler.DispatchOnce(ctx); err != nil || assigned != 1 {
		t.Fatalf("retry dispatch = %d, %v", assigned, err)
	}
	retryAssignment := fx.activeAssignment(t, "a")
	if retryAssignment.Attempt != 2 || retryAssignment.FencingToken <= taskA.FencingToken {
		t.Fatalf("retry assignment = %+v", retryAssignment)
	}
	if _, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: retryAssignment.ID, WorkerInstanceID: retryAssignment.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: retryAssignment.FencingToken,
	}); err != nil {
		t.Fatalf("retry ack error = %v", err)
	}
	if _, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: retryAssignment.ExecutionID, TaskID: retryAssignment.TaskID,
		ResultStatus: string(execution.NodeFailed),
	}); err != nil {
		t.Fatalf("second failure error = %v", err)
	}
	view, err = fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Run.State != execution.RunFailed {
		t.Fatalf("run state = %s, want FAILED", view.Run.State)
	}
}

func TestProgressUpdatesNode(t *testing.T) {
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

	now := time.Now().UTC()
	applied, err := fx.service.HandleProgress(ctx, ProgressInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID,
		ProgressPercent: 42, ProgressStage: "encode", ProgressMessage: "encoding frames",
		UpdatedAt: now, Sequence: 2,
	})
	if err != nil || !applied {
		t.Fatalf("HandleProgress() = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	node := view.Nodes[0]
	if node.ProgressPercent != 42 || node.ProgressStage != "encode" || node.ProgressSequence != 2 {
		t.Fatalf("node progress = %+v", node)
	}

	applied, err = fx.service.HandleProgress(ctx, ProgressInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID,
		ProgressPercent: 10, ProgressStage: "late", UpdatedAt: now.Add(-time.Second), Sequence: 1,
	})
	if err != nil || applied {
		t.Fatalf("stale progress = %v, %v", applied, err)
	}
	view, err = fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Nodes[0].ProgressPercent != 42 {
		t.Fatalf("stale progress overwrote node: %+v", view.Nodes[0])
	}
}

func TestSandboxRejectionIsRecorded(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if _, err := fx.scheduler.DispatchOnce(ctx); err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	taskA := fx.activeAssignment(t, "a")
	applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusRejected), FencingToken: taskA.FencingToken,
		RejectionCode: "SANDBOX_UNAVAILABLE", RejectionMessage: "no sandbox runtime",
	})
	if err != nil || !applied {
		t.Fatalf("HandleAcknowledgement() = %v, %v", applied, err)
	}
	var failurePayload map[string]any
	for _, message := range fx.store.OutboxMessages() {
		if message.Type == EventWorkflowFailed {
			if err := json.Unmarshal(message.Payload, &failurePayload); err != nil {
				t.Fatalf("decode failure event: %v", err)
			}
		}
	}
	if failurePayload["rejection_code"] != "SANDBOX_UNAVAILABLE" ||
		failurePayload["reason"] != "no sandbox runtime" {
		t.Fatalf("failure payload = %v", failurePayload)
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

func TestResultBeforeAcknowledgementAcceptWithinDeadline(t *testing.T) {
	fx := newExecutionFixture(t)
	ctx := context.Background()
	if assigned, err := fx.scheduler.DispatchOnce(ctx); err != nil || assigned != 1 {
		t.Fatalf("DispatchOnce() = %d, %v", assigned, err)
	}
	taskA := fx.activeAssignment(t, "a")
	if taskA.Status != assignment.StatusPending {
		t.Fatalf("assignment status = %s, want PENDING", taskA.Status)
	}
	applied, err := fx.service.HandleResult(ctx, ResultInput{
		ExecutionID: taskA.ExecutionID, TaskID: taskA.TaskID, ResultStatus: string(execution.NodeSucceeded),
	})
	if err != nil || !applied {
		t.Fatalf("HandleResult() = %v, %v", applied, err)
	}
	if applied, err := fx.service.HandleAcknowledgement(ctx, AcknowledgementInput{
		AssignmentID: taskA.ID, WorkerInstanceID: taskA.WorkerInstanceID,
		Status: string(assignment.StatusAccepted), FencingToken: taskA.FencingToken,
	}); err != nil || applied {
		t.Fatalf("late acknowledgement = %v, %v", applied, err)
	}
	view, err := fx.serviceView(t)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if view.Nodes[0].State != execution.NodeSucceeded || view.Nodes[1].State != execution.NodeReady {
		t.Fatalf("unexpected nodes: %+v, %+v", view.Nodes[0], view.Nodes[1])
	}
}
