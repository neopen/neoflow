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

func TestCheckpointRepositoryIntegration(t *testing.T) {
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
		TenantID: tenantID, Document: []byte(fmt.Sprintf(schedulerIntegrationDocument, "noop", "agent-checkpoint")),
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
		_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, "checkpoint-"+created.ID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		pool.Close()
	})

	now := time.Now().UTC()
	node := run.Nodes[0]
	if node.State != execution.NodeReady {
		t.Fatalf("node state = %s", node.State)
	}
	expectedNode := node.Revision
	if err := node.TransitionTo(execution.NodeRunning, now); err != nil {
		t.Fatalf("node transition error = %v", err)
	}
	node.FencingToken = 7
	record, err := assignment.New(assignment.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, WorkflowID: created.ID, RunID: run.Run.ID,
		NodeExecutionID: node.ID, NodeID: node.NodeID, TaskID: uuid.NewString(), ExecutionID: uuid.NewString(),
		AgentID: "agent-checkpoint", AgentVersion: "1.0.0", WorkerID: "worker-checkpoint",
		WorkerInstanceID: "worker-instance-checkpoint", NeoTaskInstanceID: "neotask-checkpoint",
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

	service, err := recoveryapp.NewService(transactor, idgen.UUIDv7{}, clock.System{}, newTestDispatcher(t, transactor))
	if err != nil {
		t.Fatalf("recovery NewService() error = %v", err)
	}
	checkpointID := "checkpoint-" + created.ID
	result, err := service.HandleCheckpoint(ctx, recoveryapp.CheckpointInput{
		ReportID: uuid.NewString(), CheckpointID: checkpointID, ExecutionID: record.ExecutionID,
		AssignmentID: record.ID, FencingToken: record.FencingToken, Sequence: 1, StateVersion: 3,
		Resource:  json.RawMessage(`{"resource_id":"` + checkpointID + `","resource_type":"OTHER"}`),
		CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("HandleCheckpoint() error = %v", err)
	}
	if !result.Applied || result.Status != "ACCEPTED" {
		t.Fatalf("result = %+v", result)
	}

	var loaded *recovery.Checkpoint
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Checkpoints().Get(ctx, checkpointID)
		loaded = item
		return err
	}); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.Sequence != 1 || loaded.FencingToken != 7 || loaded.NodeExecutionID != node.ID ||
		loaded.Status != recovery.CheckpointActive || loaded.UpdatedAt.IsZero() {
		t.Fatalf("loaded checkpoint = %+v", loaded)
	}
	var latest *recovery.Checkpoint
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Checkpoints().LatestByNodeExecution(ctx, node.ID)
		latest = item
		return err
	}); err != nil {
		t.Fatalf("LatestByNodeExecution() error = %v", err)
	}
	if latest.ID != checkpointID || latest.Sequence != 1 {
		t.Fatalf("latest checkpoint = %+v", latest)
	}

	secondID := "checkpoint-" + created.ID + "-2"
	result, err = service.HandleCheckpoint(ctx, recoveryapp.CheckpointInput{
		ReportID: uuid.NewString(), CheckpointID: secondID, ExecutionID: record.ExecutionID,
		AssignmentID: record.ID, FencingToken: record.FencingToken, Sequence: 2, StateVersion: 4,
		Resource:  json.RawMessage(`{"resource_id":"` + secondID + `","resource_type":"OTHER"}`),
		CreatedAt: now.Add(time.Second),
	})
	if err != nil || !result.Applied || result.Status != "ACCEPTED" {
		t.Fatalf("second HandleCheckpoint() = %+v, %v", result, err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Checkpoints().Get(ctx, checkpointID)
		if err != nil {
			return err
		}
		if item.Status != recovery.CheckpointSuperseded || item.SupersededBy != secondID {
			t.Fatalf("superseded checkpoint = %+v", item)
		}
		active, err := store.Checkpoints().ListActive(ctx, 100)
		if err != nil {
			return err
		}
		foundSecond, foundFirst := false, false
		for _, entry := range active {
			if entry.ID == secondID {
				foundSecond = true
			}
			if entry.ID == checkpointID {
				foundFirst = true
			}
		}
		if !foundSecond || foundFirst {
			t.Fatalf("active checkpoints = %+v", active)
		}
		latest, err := store.Checkpoints().LatestByNodeExecution(ctx, node.ID)
		if err != nil {
			return err
		}
		if latest.ID != secondID || latest.Status != recovery.CheckpointActive {
			t.Fatalf("latest checkpoint = %+v", latest)
		}
		if err := store.Checkpoints().Expire(ctx, secondID, now.Add(2*time.Second)); err != nil {
			return err
		}
		expired, err := store.Checkpoints().Get(ctx, secondID)
		if err != nil {
			return err
		}
		if expired.Status != recovery.CheckpointExpired {
			t.Fatalf("expired checkpoint = %+v", expired)
		}
		if _, err := store.Checkpoints().LatestByNodeExecution(ctx, node.ID); err == nil {
			t.Fatal("LatestByNodeExecution() should ignore expired checkpoints")
		}
		return nil
	}); err != nil {
		t.Fatalf("checkpoint lifecycle error = %v", err)
	}

	var ackType, ackTopic string
	if err := pool.QueryRow(ctx,
		`SELECT type, topic FROM outbox_messages WHERE subject_id = $1`, checkpointID).
		Scan(&ackType, &ackTopic); err != nil {
		t.Fatalf("load ack outbox: %v", err)
	}
	if ackType != protocol.TypeCheckpointAck || ackTopic != protocol.TopicExecutionCheckpointAckPrefix+record.WorkerInstanceID {
		t.Fatalf("ack = %s/%s", ackType, ackTopic)
	}
}
