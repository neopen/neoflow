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
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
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
	var recoveryID string
	t.Cleanup(func() {
		bg := context.Background()
		if recoveryID != "" {
			_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, recoveryID)
		}
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	now := time.Now().UTC()
	node := run.Nodes[0]
	expectedNode := node.Revision
	if err := node.TransitionTo(execution.NodeRunning, now); err != nil {
		t.Fatalf("node transition error = %v", err)
	}
	node.FencingToken = 7
	record, err := assignment.New(assignment.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		NodeExecutionID: node.ID, NodeID: node.NodeID, TaskID: uuid.NewString(), ExecutionID: uuid.NewString(),
		AgentID: "agent-recovery", AgentVersion: "1.0.0", WorkerID: "worker-recovery",
		WorkerInstanceID: "worker-instance-recovery", NeoTaskInstanceID: "neotask-recovery",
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

	service, err := recoveryapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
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
	recoveryID = result.RecoveryID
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
	if loaded.ID != recoveryID || loaded.Decision != recovery.DecisionManual ||
		loaded.PreviousFencingToken != 7 || loaded.DecidedAt == nil {
		t.Fatalf("loaded recovery = %+v", loaded)
	}

	var decisionType, decisionTopic string
	if err := pool.QueryRow(ctx,
		`SELECT type, topic FROM outbox_messages WHERE subject_id = $1`, recoveryID).
		Scan(&decisionType, &decisionTopic); err != nil {
		t.Fatalf("load decision outbox: %v", err)
	}
	if decisionType != protocol.TypeRecoveryDecided ||
		decisionTopic != protocol.TopicExecutionRecoveryDecisionPrefix+record.WorkerInstanceID {
		t.Fatalf("decision outbox = %s/%s", decisionType, decisionTopic)
	}
}
