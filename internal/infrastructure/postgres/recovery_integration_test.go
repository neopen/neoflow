// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	executionapp "github.com/neopen/neoflow/internal/application/execution"
	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

const recoveryIntegrationDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: recovery-integration
  version: 1
spec:
  nodes:
    - id: a
      taskType: %[1]s
      agent: %[2]s
      retry:
        maxAttempts: 3
  edges:
    - from: START
      to: a
    - from: a
      to: END
`

func TestRecoveryRecordIntegration(t *testing.T) {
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
	transactor := NewTransactor(pool)
	workflowService, err := workflowapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	tenantID := uuid.NewString()
	created, err := workflowService.Create(ctx, workflowapp.CreateInput{
		TenantID: tenantID, Document: []byte(fmt.Sprintf(schedulerIntegrationDocument, "noop", "agent-recovery")),
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	run, err := workflowService.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}
	var recoveryIDs []string
	t.Cleanup(func() {
		bg := context.Background()
		for _, id := range recoveryIDs {
			_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, id)
		}
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	now := time.Now().UTC()
	node := run.Nodes[0]
	workerInstanceID := "worker-instance-" + uuid.NewString()
	expectedNode := node.Revision
	if err := node.TransitionTo(execution.NodeRunning, now); err != nil {
		t.Fatalf("node transition error = %v", err)
	}
	node.FencingToken = 7
	record, err := assignment.New(assignment.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		NodeExecutionID: node.ID, NodeID: node.NodeID, TaskID: uuid.NewString(), ExecutionID: uuid.NewString(),
		AgentID: "agent-recovery", AgentVersion: "1.0.0", WorkerID: "worker-recovery",
		WorkerInstanceID: workerInstanceID, NeoTaskInstanceID: "neotask-recovery",
		Attempt: 1, FencingToken: 7, LeaseID: uuid.NewString(), DispatchedAt: now,
		AcceptDeadlineAt: now.Add(time.Minute), LeaseExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("assignment.New() error = %v", err)
	}
	if err := record.Accept(now); err != nil {
		t.Fatalf("assignment.Accept() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
			return err
		}
		return store.Assignments().Create(ctx, record)
	}); err != nil {
		t.Fatalf("seed assignment error = %v", err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO fencing_counters (scope_id, value) VALUES ($1, $2)
		 ON CONFLICT (scope_id) DO UPDATE SET value = GREATEST(fencing_counters.value, $2)`,
		node.ID, record.FencingToken); err != nil {
		t.Fatalf("seed fencing counter error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM fencing_counters WHERE scope_id = $1`, node.ID)
	})

	service, err := recoveryapp.NewService(transactor, idgen.UUIDv7{}, clock.System{}, newTestDispatcher(t, transactor))
	if err != nil {
		t.Fatalf("recovery NewService() error = %v", err)
	}
	executionService, err := executionapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("execution NewService() error = %v", err)
	}
	service = service.WithRunAborter(executionService)
	requestID := uuid.NewString()
	result, err := service.HandleRecoveryRequest(ctx, recoveryapp.RecoveryRequestInput{
		RequestID: requestID, ExecutionID: record.ExecutionID, NodeExecutionID: record.NodeExecutionID,
		AssignmentID: record.ID, WorkerInstanceID: record.WorkerInstanceID,
		Reason: "LEASE_EXPIRED", Message: "lease expired", RequestedAt: now,
	})
	if err != nil {
		t.Fatalf("HandleRecoveryRequest() error = %v", err)
	}
	recoveryIDs = append(recoveryIDs, result.RecoveryID)
	if !result.Applied || result.Decision != recovery.DecisionManual || result.Status != recovery.RecordInProgress {
		t.Fatalf("result = %+v", result)
	}

	var loaded *recovery.Record
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Recoveries().GetByRequestID(ctx, requestID)
		loaded = item
		return err
	}); err != nil {
		t.Fatalf("GetByRequestID() error = %v", err)
	}
	if loaded.ID != result.RecoveryID || loaded.Decision != recovery.DecisionManual ||
		loaded.PreviousFencingToken != 7 || loaded.DecidedAt == nil {
		t.Fatalf("loaded recovery = %+v", loaded)
	}

	var decisionType, decisionTopic string
	if err := pool.QueryRow(ctx,
		`SELECT type, topic FROM outbox_messages WHERE subject_id = $1`, result.RecoveryID).
		Scan(&decisionType, &decisionTopic); err != nil {
		t.Fatalf("load decision outbox: %v", err)
	}
	if decisionType != protocol.TypeRecoveryDecided ||
		decisionTopic != protocol.TopicExecutionRecoveryDecisionPrefix+record.WorkerInstanceID {
		t.Fatalf("decision outbox = %s/%s", decisionType, decisionTopic)
	}

	workerID := "worker-" + uuid.NewString()
	instance, err := registry.Register(registry.RegisterParams{
		WorkerInstanceID: workerInstanceID, NeoTaskInstanceID: "neotask-" + uuid.NewString(),
		WorkerID: workerID, RuntimeVersion: "1.4.0", RegistrationID: "registration-" + uuid.NewString(),
		RegistrationHash: "hash", Advertisements: json.RawMessage(`[{
			"advertisement_id": "ad-1",
			"worker_id": "` + workerID + `",
			"worker_instance_id": "` + workerInstanceID + `",
			"agent_id": "agent-recovery",
			"agent_version": "1.0.0",
			"advertisement_version": 1,
			"capabilities": [{"capability_type": "noop", "capability_version": "1.0.0"}],
			"reported_at": "2026-12-03T00:00:00Z",
			"replay_safety": "SAFE"
		}]`),
		RegisteredAt: now, ExpiresAt: now.Add(time.Hour), Now: now,
	})
	if err != nil {
		t.Fatalf("registry.Register() error = %v", err)
	}
	if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 1, registry.StatusReady,
		registry.HeartbeatLoad{}, now, now); err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workers().Create(ctx, instance)
	}); err != nil {
		t.Fatalf("create worker error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM worker_instances WHERE worker_instance_id = $1`, instance.WorkerInstanceID)
	})

	blockedRequestID := uuid.NewString()
	blocked, err := service.HandleRecoveryRequest(ctx, recoveryapp.RecoveryRequestInput{
		RequestID: blockedRequestID, ExecutionID: record.ExecutionID, NodeExecutionID: record.NodeExecutionID,
		AssignmentID: record.ID, WorkerInstanceID: record.WorkerInstanceID,
		Reason: "LEASE_EXPIRED", Message: "lease expired", RequestedAt: now,
	})
	if err != nil {
		t.Fatalf("HandleRecoveryRequest(blocked) error = %v", err)
	}
	if !blocked.Applied || blocked.Decision != recovery.DecisionManual || blocked.Status != recovery.RecordInProgress {
		t.Fatalf("open manual should block automatic requeue: %+v", blocked)
	}
	recoveryIDs = append(recoveryIDs, blocked.RecoveryID)
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Assignments().Get(ctx, record.ID)
		if err != nil {
			return err
		}
		expected := item.Revision
		if err := item.Revoke(now); err != nil {
			return err
		}
		return store.Assignments().Update(ctx, item, expected)
	}); err != nil {
		t.Fatalf("release blocked worker capacity error = %v", err)
	}

	created2, err := workflowService.Create(ctx, workflowapp.CreateInput{
		TenantID: tenantID, Document: []byte(fmt.Sprintf(recoveryIntegrationDocument, "noop", "agent-recovery")),
	})
	if err != nil {
		t.Fatalf("Create(requeue workflow) error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM workflows WHERE id = $1`, created2.ID)
	})
	run2, err := workflowService.StartRun(ctx, tenantID, created2.ID)
	if err != nil {
		t.Fatalf("StartRun(requeue workflow) error = %v", err)
	}
	node2 := run2.Nodes[0]
	expectedNode2 := node2.Revision
	if err := node2.TransitionTo(execution.NodeRunning, now); err != nil {
		t.Fatalf("node2 transition error = %v", err)
	}
	node2.FencingToken = 9
	record2, err := assignment.New(assignment.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, WorkflowID: created2.ID, RunID: run2.Run.ID,
		NodeExecutionID: node2.ID, NodeID: node2.NodeID, TaskID: uuid.NewString(), ExecutionID: uuid.NewString(),
		AgentID: "agent-recovery", AgentVersion: "1.0.0", WorkerID: "worker-recovery",
		WorkerInstanceID: workerInstanceID, NeoTaskInstanceID: "neotask-recovery",
		Attempt: 1, FencingToken: 9, LeaseID: uuid.NewString(), DispatchedAt: now,
		AcceptDeadlineAt: now.Add(time.Minute), LeaseExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("assignment.New(requeue) error = %v", err)
	}
	if err := record2.Accept(now); err != nil {
		t.Fatalf("assignment.Accept(requeue) error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if err := store.Nodes().Update(ctx, node2, expectedNode2); err != nil {
			return err
		}
		return store.Assignments().Create(ctx, record2)
	}); err != nil {
		t.Fatalf("seed requeue assignment error = %v", err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO fencing_counters (scope_id, value) VALUES ($1, $2)
		 ON CONFLICT (scope_id) DO UPDATE SET value = GREATEST(fencing_counters.value, $2)`,
		node2.ID, record2.FencingToken); err != nil {
		t.Fatalf("seed fencing counter(requeue) error = %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM fencing_counters WHERE scope_id = $1`, node2.ID)
	})

	requeueRequestID := uuid.NewString()
	requeued, err := service.HandleRecoveryRequest(ctx, recoveryapp.RecoveryRequestInput{
		RequestID: requeueRequestID, ExecutionID: record2.ExecutionID, NodeExecutionID: record2.NodeExecutionID,
		AssignmentID: record2.ID, WorkerInstanceID: record2.WorkerInstanceID,
		Reason: "LEASE_EXPIRED", Message: "lease expired", RequestedAt: now,
	})
	if err != nil {
		t.Fatalf("HandleRecoveryRequest(requeue) error = %v", err)
	}
	if !requeued.Applied || requeued.Decision != recovery.DecisionRequeue ||
		requeued.Status != recovery.RecordCompleted || requeued.NewAssignmentID == "" ||
		requeued.NewFencingToken <= record2.FencingToken {
		t.Fatalf("requeue result = %+v", requeued)
	}
	recoveryIDs = append(recoveryIDs, requeued.RecoveryID)

	var saved *recovery.Record
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Recoveries().GetByRequestID(ctx, requeueRequestID)
		saved = item
		return err
	}); err != nil {
		t.Fatalf("GetByRequestID(requeue) error = %v", err)
	}
	if saved.ReplaySafety != registry.ReplaySafe || saved.NewAssignmentID != requeued.NewAssignmentID ||
		saved.NewFencingToken != requeued.NewFencingToken || saved.CompletedAt == nil {
		t.Fatalf("saved requeue = %+v", saved)
	}

	var oldStatus, nodeState string
	var nodeFencing int64
	if err := pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, record2.ID).
		Scan(&oldStatus); err != nil {
		t.Fatalf("query old assignment: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT state, fencing_token FROM node_executions WHERE id = $1`, node2.ID).
		Scan(&nodeState, &nodeFencing); err != nil {
		t.Fatalf("query node execution: %v", err)
	}
	if oldStatus != string(assignment.StatusRevoked) || nodeState != string(execution.NodeRunning) ||
		nodeFencing != requeued.NewFencingToken {
		t.Fatalf("requeue state = %s/%s/%d", oldStatus, nodeState, nodeFencing)
	}

	var active *assignment.Assignment
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Assignments().Get(ctx, requeued.NewAssignmentID)
		active = item
		return err
	}); err != nil {
		t.Fatalf("load requeued assignment error = %v", err)
	}
	manualRequestID := uuid.NewString()
	manualResult, err := service.HandleRecoveryRequest(ctx, recoveryapp.RecoveryRequestInput{
		RequestID: manualRequestID, ExecutionID: active.ExecutionID, NodeExecutionID: active.NodeExecutionID,
		AssignmentID: active.ID, WorkerInstanceID: active.WorkerInstanceID,
		Reason: "OTHER", Message: "operator checkpoint inspection", RequestedAt: now, ForceManual: true,
	})
	if err != nil {
		t.Fatalf("HandleRecoveryRequest(manual) error = %v", err)
	}
	if !manualResult.Applied || manualResult.Decision != recovery.DecisionManual ||
		manualResult.Status != recovery.RecordInProgress {
		t.Fatalf("manual result = %+v", manualResult)
	}
	recoveryIDs = append(recoveryIDs, manualResult.RecoveryID)

	resolvedManual, err := service.ResolveManual(ctx, recoveryapp.ResolveManualInput{
		TenantID: tenantID, WorkflowID: created2.ID, RunID: run2.Run.ID,
		RecoveryID: manualResult.RecoveryID, Action: recoveryapp.ManualActionRequeue,
		Message: "operator approved retry",
	})
	if err != nil {
		t.Fatalf("ResolveManual(REQUEUE) error = %v", err)
	}
	if !resolvedManual.Applied || resolvedManual.Recovery == nil ||
		resolvedManual.Recovery.Status != recovery.RecordCompleted ||
		resolvedManual.Recovery.NewAssignmentID == "" ||
		resolvedManual.Recovery.NewAssignmentID == active.ID ||
		resolvedManual.Recovery.NewFencingToken <= active.FencingToken ||
		resolvedManual.Recovery.CompletedAt == nil ||
		resolvedManual.Recovery.Revision != 2 {
		t.Fatalf("resolvedManual = %+v", resolvedManual)
	}
	idempotent, err := service.ResolveManual(ctx, recoveryapp.ResolveManualInput{
		TenantID: tenantID, WorkflowID: created2.ID, RunID: run2.Run.ID,
		RecoveryID: manualResult.RecoveryID, Action: recoveryapp.ManualActionRequeue,
	})
	if err != nil || idempotent.Applied || idempotent.Recovery.Revision != 2 {
		t.Fatalf("idempotent resolve = %+v, %v", idempotent, err)
	}
	listed, err := service.ListRecoveries(ctx, tenantID, created2.ID, run2.Run.ID)
	if err != nil {
		t.Fatalf("ListRecoveries() error = %v", err)
	}
	if len(listed) != 2 || listed[0].ID != requeued.RecoveryID || listed[1].ID != manualResult.RecoveryID {
		t.Fatalf("listed recoveries = %+v", listed)
	}
	loadedManual, err := service.GetRecovery(ctx, tenantID, created2.ID, run2.Run.ID, manualResult.RecoveryID)
	if err != nil {
		t.Fatalf("GetRecovery() error = %v", err)
	}
	if loadedManual.Status != recovery.RecordCompleted ||
		loadedManual.NewAssignmentID != resolvedManual.Recovery.NewAssignmentID ||
		loadedManual.NewFencingToken != resolvedManual.Recovery.NewFencingToken ||
		loadedManual.CompletedAt == nil || loadedManual.Revision != 2 {
		t.Fatalf("loaded manual recovery = %+v", loadedManual)
	}
	if err := pool.QueryRow(ctx, `SELECT state, fencing_token FROM node_executions WHERE id = $1`, node2.ID).
		Scan(&nodeState, &nodeFencing); err != nil {
		t.Fatalf("query manual requeue node execution: %v", err)
	}
	if nodeState != string(execution.NodeRunning) || nodeFencing != resolvedManual.Recovery.NewFencingToken {
		t.Fatalf("manual requeue node = %s/%d", nodeState, nodeFencing)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, active.ID).
		Scan(&oldStatus); err != nil {
		t.Fatalf("query manual requeue old assignment: %v", err)
	}
	if oldStatus != string(assignment.StatusRevoked) {
		t.Fatalf("manual requeue old assignment status = %s, want REVOKED", oldStatus)
	}

	aborted, err := service.ResolveManual(ctx, recoveryapp.ResolveManualInput{
		TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		RecoveryID: result.RecoveryID, Action: recoveryapp.ManualActionAbort,
		Message: "operator aborted run",
	})
	if err != nil {
		t.Fatalf("ResolveManual(ABORT) error = %v", err)
	}
	if !aborted.Applied || aborted.Recovery.Decision != recovery.DecisionManual ||
		aborted.Recovery.Status != recovery.RecordAborted || aborted.Recovery.CompletedAt == nil {
		t.Fatalf("aborted = %+v", aborted)
	}
	for _, recoveryID := range []string{result.RecoveryID, blocked.RecoveryID} {
		var status, message string
		var completedAt *time.Time
		if err := pool.QueryRow(ctx,
			`SELECT recovery_status, message, completed_at FROM recovery_records WHERE recovery_id = $1`,
			recoveryID).Scan(&status, &message, &completedAt); err != nil {
			t.Fatalf("query aborted recovery %s: %v", recoveryID, err)
		}
		if status != string(recovery.RecordAborted) || completedAt == nil {
			t.Fatalf("aborted recovery %s = %s/%v", recoveryID, status, completedAt)
		}
	}
	var runState, workflowState, runNodeState string
	if err := pool.QueryRow(ctx, `SELECT status FROM workflow_runs WHERE id = $1`, run.Run.ID).
		Scan(&runState); err != nil {
		t.Fatalf("query aborted run: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM workflows WHERE id = $1`, created.ID).
		Scan(&workflowState); err != nil {
		t.Fatalf("query aborted workflow: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT state FROM node_executions WHERE id = $1`, node.ID).
		Scan(&runNodeState); err != nil {
		t.Fatalf("query aborted node: %v", err)
	}
	if runState != string(execution.RunFailed) || workflowState != string(workflow.StatusFailed) ||
		runNodeState != string(execution.NodeCancelled) {
		t.Fatalf("aborted state = run %s workflow %s node %s", runState, workflowState, runNodeState)
	}
	var failedCode, failedReason string
	if err := pool.QueryRow(ctx,
		`SELECT payload->>'rejection_code', payload->>'reason'
		 FROM outbox_messages WHERE subject_id = $1 AND type = 'workflow.failed'
		 ORDER BY occurred_at DESC LIMIT 1`, created.ID).Scan(&failedCode, &failedReason); err != nil {
		t.Fatalf("query workflow.failed event: %v", err)
	}
	if failedCode != "MANUAL_RECOVERY_ABORT" || failedReason != "operator aborted run" {
		t.Fatalf("workflow.failed event = %s/%s", failedCode, failedReason)
	}
}
