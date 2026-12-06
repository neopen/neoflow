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
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
)

func TestExecutionTimeoutIntegration(t *testing.T) {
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
		TenantID: tenantID, Document: []byte(fmt.Sprintf(schedulerIntegrationDocument, "noop", "agent-timeout")),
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
		_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	now := time.Now().UTC()
	node := run.Nodes[0]
	expectedNode := node.Revision
	if err := node.TransitionTo(execution.NodeRunning, now); err != nil {
		t.Fatalf("node transition error = %v", err)
	}
	started := now.Add(-11 * time.Minute)
	node.StartedAt = &started
	record, err := assignment.New(assignment.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		NodeExecutionID: node.ID, NodeID: node.NodeID, TaskID: uuid.NewString(), ExecutionID: uuid.NewString(),
		AgentID: "agent-timeout", AgentVersion: "1.0.0", WorkerID: "worker-timeout",
		WorkerInstanceID: "worker-instance-timeout", NeoTaskInstanceID: "neotask-timeout",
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

	service, err := executionapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("execution NewService() error = %v", err)
	}
	expired, err := service.ExpireTimedOutNodes(ctx, 1000)
	if err != nil || expired < 1 {
		t.Fatalf("ExpireTimedOutNodes() = %d, %v", expired, err)
	}

	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		loadedNode, err := store.Nodes().Get(ctx, node.ID)
		if err != nil {
			return err
		}
		if loadedNode.State != execution.NodeTimedOut || loadedNode.StartedAt == nil {
			t.Fatalf("node = %+v", loadedNode)
		}
		loadedRun, err := store.Runs().GetByID(ctx, run.Run.ID)
		if err != nil {
			return err
		}
		if loadedRun.State != execution.RunFailed {
			t.Fatalf("run state = %s", loadedRun.State)
		}
		loadedAssignment, err := store.Assignments().Get(ctx, record.ID)
		if err != nil {
			return err
		}
		if loadedAssignment.Status != assignment.StatusRevoked {
			t.Fatalf("assignment status = %s", loadedAssignment.Status)
		}
		item, err := store.Workflows().Get(ctx, tenantID, created.ID)
		if err != nil {
			return err
		}
		if item.Status != workflow.StatusFailed {
			t.Fatalf("workflow status = %s", item.Status)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify timeout state: %v", err)
	}
}
