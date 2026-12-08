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
	schedulerapp "github.com/neopen/neoflow/internal/application/scheduler"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

const schedulerIntegrationDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: scheduler-integration
  version: 1
spec:
  nodes:
    - id: a
      taskType: %[1]s
      agent: %[2]s
  edges:
    - from: START
      to: a
    - from: a
      to: END
`

func TestSchedulerDispatchIntegration(t *testing.T) {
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
	agentID := "agent-" + uuid.NewString()
	taskType := "sched." + uuid.NewString()[:8]
	created, err := workflowService.Create(ctx, workflowapp.CreateInput{
		TenantID: tenantID, Document: []byte(fmt.Sprintf(schedulerIntegrationDocument, taskType, agentID)),
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	run, err := workflowService.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}

	now := time.Now().UTC()
	workerID := "worker-" + uuid.NewString()
	instance, err := registry.Register(registry.RegisterParams{
		WorkerInstanceID:  "worker-instance-" + uuid.NewString(),
		NeoTaskInstanceID: "neotask-" + uuid.NewString(), WorkerID: workerID,
		RuntimeVersion: "1.4.0", RegistrationID: "registration-" + uuid.NewString(),
		RegistrationHash: "hash", Advertisements: json.RawMessage(`[{
			"advertisement_id": "ad-1",
			"worker_id": "` + workerID + `",
			"worker_instance_id": "worker-instance",
			"agent_id": "` + agentID + `",
			"agent_version": "1.0.0",
			"advertisement_version": 1,
			"capabilities": [{"capability_type": "` + taskType + `", "capability_version": "1.0.0"}],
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
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workers().Create(ctx, instance)
	}); err != nil {
		t.Fatalf("create worker error = %v", err)
	}

	scheduler, err := schedulerapp.NewService(transactor, idgen.UUIDv7{}, clock.System{}, "0.1.0", schedulerapp.DefaultOptions())
	if err != nil {
		t.Fatalf("scheduler NewService() error = %v", err)
	}

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1 OR subject_id IN
			(SELECT id::text FROM assignments WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_runs WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM node_dependencies WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_nodes WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_versions WHERE workflow_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM worker_instances WHERE worker_instance_id = $1`, instance.WorkerInstanceID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	assigned, err := scheduler.DispatchOnce(ctx)
	if err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	if assigned != 1 {
		t.Fatalf("assigned = %d, want 1", assigned)
	}

	var (
		assignmentID string
		token        int64
		attempt      int
		state        string
		topic        string
		payload      []byte
	)
	if err := pool.QueryRow(ctx,
		`SELECT id::text FROM assignments WHERE run_id = $1`, run.Run.ID).Scan(&assignmentID); err != nil {
		t.Fatalf("query assignment: %v", err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT state, attempt, fencing_token FROM node_executions WHERE run_id = $1`, run.Run.ID).
		Scan(&state, &attempt, &token); err != nil {
		t.Fatalf("query node execution: %v", err)
	}
	if state != string(execution.NodeRunning) || attempt != 1 || token != 1 {
		t.Fatalf("node = state %s attempt %d token %d", state, attempt, token)
	}
	if err := pool.QueryRow(ctx,
		`SELECT topic, payload FROM outbox_messages WHERE subject_id = $1 AND type = $2`,
		assignmentID, protocol.TypeExecutionAssign).Scan(&topic, &payload); err != nil {
		t.Fatalf("query dispatch outbox: %v", err)
	}
	if topic != protocol.TopicExecutionAssignPrefix+instance.WorkerInstanceID {
		t.Errorf("topic = %q", topic)
	}
	var document map[string]any
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatalf("decode dispatch payload: %v", err)
	}
	if document["assignment"] == nil || document["task"] == nil {
		t.Errorf("unexpected dispatch payload: %+v", document)
	}

	if _, err := pool.Exec(ctx, `UPDATE assignments SET status = 'ACCEPTED' WHERE id = $1`, assignmentID); err != nil {
		t.Fatalf("accept assignment: %v", err)
	}
	var acceptedByWorker []*assignment.Assignment
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Assignments().ListAcceptedByWorkerInstance(ctx, instance.WorkerInstanceID)
		acceptedByWorker = items
		return err
	}); err != nil {
		t.Fatalf("ListAcceptedByWorkerInstance() error = %v", err)
	}
	if len(acceptedByWorker) != 1 || acceptedByWorker[0].ID != assignmentID ||
		acceptedByWorker[0].Lease.Status != assignment.LeaseActive {
		t.Fatalf("accepted assignments for worker = %+v", acceptedByWorker)
	}
	if _, err := pool.Exec(ctx, `UPDATE leases SET expires_at = $2 WHERE assignment_id = $1`,
		assignmentID, time.Now().UTC().Add(-time.Minute)); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	var expiredAssignments []*assignment.Assignment
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Assignments().ListAcceptedLeaseExpired(ctx, time.Now().UTC(), 1000)
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.ID == assignmentID {
				expiredAssignments = append(expiredAssignments, item)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ListAcceptedLeaseExpired() error = %v", err)
	}
	if len(expiredAssignments) != 1 || expiredAssignments[0].Lease.Status != assignment.LeaseActive {
		t.Fatalf("expired assignments = %+v", expiredAssignments)
	}

	assigned, err = scheduler.DispatchOnce(ctx)
	if err != nil {
		t.Fatalf("second DispatchOnce() error = %v", err)
	}
	if assigned != 0 {
		t.Fatalf("second assigned = %d, want 0", assigned)
	}

	if _, err := workflowService.CancelRun(ctx, tenantID, created.ID, run.Run.ID); err != nil {
		t.Fatalf("CancelRun() error = %v", err)
	}
	var assignmentStatus string
	if err := pool.QueryRow(ctx,
		`SELECT status FROM assignments WHERE id = $1`, assignmentID).Scan(&assignmentStatus); err != nil {
		t.Fatalf("query assignment status: %v", err)
	}
	if assignmentStatus != "REVOKED" {
		t.Fatalf("assignment status = %s, want REVOKED", assignmentStatus)
	}
}

func newTestDispatcher(t *testing.T, tx ports.Transactor) *schedulerapp.Service {
	t.Helper()
	service, err := schedulerapp.NewService(tx, idgen.UUIDv7{}, clock.System{}, "0.3.0", schedulerapp.DefaultOptions())
	if err != nil {
		t.Fatalf("scheduler NewService() error = %v", err)
	}
	return service
}
