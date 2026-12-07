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

	executionapp "github.com/neopen/neoflow/internal/application/execution"
	"github.com/neopen/neoflow/internal/application/ports"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

func TestLeaseRenewalIntegration(t *testing.T) {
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
		TenantID: tenantID, Document: []byte(fmt.Sprintf(schedulerIntegrationDocument, "noop", "agent-renewal")),
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	run, err := workflowService.StartRun(ctx, tenantID, created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}
	var assignmentID string
	t.Cleanup(func() {
		bg := context.Background()
		if assignmentID != "" {
			_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, assignmentID)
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
		AgentID: "agent-renewal", AgentVersion: "1.0.0", WorkerID: "worker-renewal",
		WorkerInstanceID: "worker-instance-renewal", NeoTaskInstanceID: "neotask-renewal",
		Attempt: 1, FencingToken: 7, LeaseID: uuid.NewString(), DispatchedAt: now,
		AcceptDeadlineAt: now.Add(time.Minute), LeaseExpiresAt: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("assignment.New() error = %v", err)
	}
	if err := record.Accept(now); err != nil {
		t.Fatalf("assignment.Accept() error = %v", err)
	}
	assignmentID = record.ID
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
			return err
		}
		return store.Assignments().Create(ctx, record)
	}); err != nil {
		t.Fatalf("seed assignment error = %v", err)
	}

	service, err := executionapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("execution NewService() error = %v", err)
	}
	renewalID := uuid.NewString()
	result, err := service.HandleLeaseRenewal(ctx, executionapp.RenewalInput{
		RenewalID: renewalID, LeaseID: record.Lease.ID, AssignmentID: record.ID,
		FencingToken: record.FencingToken, WorkerInstanceID: record.WorkerInstanceID,
		NeoTaskInstanceID: record.NeoTaskInstanceID, RequestedAt: now,
		RequestedExpiresAt: now.Add(10 * time.Minute),
	})
	if err != nil {
		t.Fatalf("HandleLeaseRenewal() error = %v", err)
	}
	if !result.Applied || result.Status != assignment.RenewalAccepted {
		t.Fatalf("result = %+v", result)
	}

	var loaded *assignment.Assignment
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Assignments().Get(ctx, record.ID)
		loaded = item
		return err
	}); err != nil {
		t.Fatalf("load assignment: %v", err)
	}
	if loaded.Lease.RenewCount != 1 || !loaded.Lease.ExpiresAt.After(now.Add(5*time.Minute)) {
		t.Fatalf("lease = %+v", loaded.Lease)
	}

	var renewal *assignment.Renewal
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Renewals().Get(ctx, renewalID)
		renewal = item
		return err
	}); err != nil {
		t.Fatalf("load renewal: %v", err)
	}
	if renewal.Status != assignment.RenewalAccepted || renewal.RenewCount != 1 {
		t.Fatalf("renewal = %+v", renewal)
	}

	var responseType, responseTopic string
	if err := pool.QueryRow(ctx,
		`SELECT type, topic FROM outbox_messages WHERE subject_id = $1`, record.ID).
		Scan(&responseType, &responseTopic); err != nil {
		t.Fatalf("load renewal response: %v", err)
	}
	if responseType != protocol.TypeLeaseRenewed ||
		responseTopic != protocol.TopicExecutionLeaseRenewPrefix+record.WorkerInstanceID {
		t.Fatalf("response = %s/%s", responseType, responseTopic)
	}
}
