// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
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

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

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

	requeueRequestID := uuid.NewString()
	requeued, err := service.HandleRecoveryRequest(ctx, recoveryapp.RecoveryRequestInput{
		RequestID: requeueRequestID, ExecutionID: record.ExecutionID, NodeExecutionID: record.NodeExecutionID,
		AssignmentID: record.ID, WorkerInstanceID: record.WorkerInstanceID,
		Reason: "LEASE_EXPIRED", Message: "lease expired", RequestedAt: now,
	})
	if err != nil {
		t.Fatalf("HandleRecoveryRequest(requeue) error = %v", err)
	}
	if !requeued.Applied || requeued.Decision != recovery.DecisionRequeue ||
		requeued.Status != recovery.RecordCompleted || requeued.NewAssignmentID == "" ||
		requeued.NewFencingToken <= record.FencingToken {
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
	if err := pool.QueryRow(ctx, `SELECT status FROM assignments WHERE id = $1`, record.ID).
		Scan(&oldStatus); err != nil {
		t.Fatalf("query old assignment: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT state, fencing_token FROM node_executions WHERE id = $1`, node.ID).
		Scan(&nodeState, &nodeFencing); err != nil {
		t.Fatalf("query node execution: %v", err)
	}
	if oldStatus != string(assignment.StatusRevoked) || nodeState != string(execution.NodeRunning) ||
		nodeFencing != requeued.NewFencingToken {
		t.Fatalf("requeue state = %s/%s/%d", oldStatus, nodeState, nodeFencing)
	}
}
