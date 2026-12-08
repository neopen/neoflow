// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package memory

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

var memoryNow = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

func testWorkflow(t *testing.T) *workflow.Workflow {
	t.Helper()
	item, err := workflow.New(workflow.NewParams{
		ID:                "wf-1",
		TenantID:          "tenant-1",
		Name:              "pipeline",
		DefinitionVersion: "1.0.0",
		Now:               memoryNow,
	})
	if err != nil {
		t.Fatalf("workflow.New() error = %v", err)
	}
	return item
}

func TestListReadyOrdersByPriority(t *testing.T) {
	store := NewStore()
	makeNode := func(id string, priority int, createdAt time.Time) *execution.NodeExecution {
		node, err := execution.NewNode(execution.NewNodeParams{
			ID: id, RunID: "run-1", NodeID: id, TaskType: "noop",
			Priority: priority, State: execution.NodeReady, Now: createdAt,
		})
		if err != nil {
			t.Fatalf("NewNode() error = %v", err)
		}
		return node
	}
	nodes := []*execution.NodeExecution{
		makeNode("low", 80, memoryNow),
		makeNode("high-late", 10, memoryNow.Add(time.Minute)),
		makeNode("high-early", 10, memoryNow),
	}
	ctx := context.Background()
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Nodes().CreateMany(ctx, nodes)
	}); err != nil {
		t.Fatalf("CreateMany() error = %v", err)
	}

	var ready []*execution.NodeExecution
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		items, err := tx.Nodes().ListReady(ctx, memoryNow.Add(time.Minute), 10)
		ready = items
		return err
	}); err != nil {
		t.Fatalf("ListReady() error = %v", err)
	}
	if len(ready) != 3 || ready[0].ID != "high-early" || ready[1].ID != "high-late" || ready[2].ID != "low" {
		t.Fatalf("ready order = %v", []string{ready[0].ID, ready[1].ID, ready[2].ID})
	}
}

func getWorkflow(t *testing.T, store *Store, tenantID, workflowID string) (*workflow.Workflow, error) {
	t.Helper()
	var result *workflow.Workflow
	err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		result = item
		return nil
	})
	return result, err
}

func TestWithinTxCommits(t *testing.T) {
	store := NewStore()
	item := testWorkflow(t)

	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workflows().Create(ctx, item)
	}); err != nil {
		t.Fatalf("WithinTx() error = %v", err)
	}

	loaded, err := getWorkflow(t, store, "tenant-1", "wf-1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.ID != item.ID {
		t.Errorf("loaded = %+v", loaded)
	}
}

func TestWithinTxRollsBack(t *testing.T) {
	store := NewStore()
	item := testWorkflow(t)

	rollback := errors.New("rollback")
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		if err := tx.Workflows().Create(ctx, item); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatalf("WithinTx() error = %v, want rollback", err)
	}

	if _, err := getWorkflow(t, store, "tenant-1", "wf-1"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound after rollback", err)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	store := NewStore()
	item := testWorkflow(t)
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workflows().Create(ctx, item)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	loaded, err := getWorkflow(t, store, "tenant-1", "wf-1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	loaded.Status = workflow.StatusRunning
	loaded.Revision = 99

	again, err := getWorkflow(t, store, "tenant-1", "wf-1")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if again.Status != workflow.StatusDraft || again.Revision != 1 {
		t.Errorf("store state was mutated through returned copy: %+v", again)
	}
}

func TestUpdateRejectsRevisionConflict(t *testing.T) {
	store := NewStore()
	item := testWorkflow(t)
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workflows().Create(ctx, item)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workflows().Update(ctx, item, 42)
	})
	if !errors.Is(err, ports.ErrRevisionConflict) {
		t.Fatalf("error = %v, want ErrRevisionConflict", err)
	}
}

func TestCreateRejectsDuplicate(t *testing.T) {
	store := NewStore()
	item := testWorkflow(t)

	err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		if err := tx.Workflows().Create(ctx, item); err != nil {
			return err
		}
		return tx.Workflows().Create(ctx, item)
	})
	if !errors.Is(err, ports.ErrAlreadyExists) {
		t.Fatalf("error = %v, want ErrAlreadyExists", err)
	}
}

func testDefinition() ports.Definition {
	return ports.Definition{
		ID:         "def-1",
		WorkflowID: "wf-1",
		Version:    1,
		Name:       "pipeline",
		Nodes: []dag.Node{
			{ID: "a", TaskType: "noop", Join: dag.JoinAll},
			{ID: "b", TaskType: "noop", Agent: "agent-1"},
		},
		Edges: []dag.Edge{
			{From: dag.StartNodeID, To: "a"},
			{From: "a", To: "b"},
			{From: "b", To: dag.EndNodeID},
		},
		CreatedAt: memoryNow,
	}
}

func getDefinition(t *testing.T, store *Store, workflowID string, version uint64) (ports.Definition, error) {
	t.Helper()
	var result ports.Definition
	err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Definitions().Get(ctx, workflowID, version)
		if err != nil {
			return err
		}
		result = item
		return nil
	})
	return result, err
}

func TestDefinitionRoundTrip(t *testing.T) {
	store := NewStore()
	item := testDefinition()
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Definitions().Create(ctx, item)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	loaded, err := getDefinition(t, store, "wf-1", 1)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.ID != item.ID || loaded.Name != item.Name || len(loaded.Nodes) != 2 || len(loaded.Edges) != 3 {
		t.Fatalf("loaded = %+v, want %+v", loaded, item)
	}

	loaded.Nodes[0].ID = "mutated"
	loaded.Edges[0].To = "mutated"
	again, err := getDefinition(t, store, "wf-1", 1)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if again.Nodes[0].ID != "a" || again.Edges[0].To != "a" {
		t.Errorf("definition was mutated through returned copy: %+v", again)
	}
}

func TestDefinitionRejectsDuplicate(t *testing.T) {
	store := NewStore()
	item := testDefinition()
	err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		if err := tx.Definitions().Create(ctx, item); err != nil {
			return err
		}
		return tx.Definitions().Create(ctx, item)
	})
	if !errors.Is(err, ports.ErrAlreadyExists) {
		t.Fatalf("error = %v, want ErrAlreadyExists", err)
	}
}

func TestDefinitionNotFound(t *testing.T) {
	store := NewStore()
	if _, err := getDefinition(t, store, "wf-1", 1); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound", err)
	}
}

func TestDefinitionRollsBack(t *testing.T) {
	store := NewStore()
	item := testDefinition()
	rollback := errors.New("rollback")
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		if err := tx.Definitions().Create(ctx, item); err != nil {
			return err
		}
		return rollback
	}); !errors.Is(err, rollback) {
		t.Fatalf("WithinTx() error = %v, want rollback", err)
	}

	if _, err := getDefinition(t, store, "wf-1", 1); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound after rollback", err)
	}
}

func TestOutboxReturnsCopy(t *testing.T) {
	store := NewStore()
	message := ports.OutboxMessage{
		ID:      "evt-1",
		Type:    "workflow.created",
		Payload: json.RawMessage(`{"workflow_id":"wf-1"}`),
	}
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Outbox().Append(ctx, message)
	}); err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	messages := store.OutboxMessages()
	messages[0].Payload[0] = '['

	again := store.OutboxMessages()
	if string(again[0].Payload) != `{"workflow_id":"wf-1"}` {
		t.Errorf("outbox payload was mutated through returned copy: %s", again[0].Payload)
	}
}

func TestOutboxDeadLetterListAndRequeue(t *testing.T) {
	store := NewStore()
	ctx := context.Background()
	firstDead := memoryNow.Add(-time.Hour)
	secondDead := memoryNow.Add(-30 * time.Minute)
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		for _, id := range []string{"evt-due", "evt-dead-2", "evt-dead-1", "evt-published"} {
			if err := tx.Outbox().Append(ctx, ports.OutboxMessage{ID: id, Type: "workflow.updated"}); err != nil {
				return err
			}
		}
		if err := tx.Outbox().MarkDeadLettered(ctx, "evt-dead-1", 3, "first failure", firstDead); err != nil {
			return err
		}
		if err := tx.Outbox().MarkDeadLettered(ctx, "evt-dead-2", 5, "second failure", secondDead); err != nil {
			return err
		}
		if err := tx.Outbox().MarkPublished(ctx, "evt-published", memoryNow); err != nil {
			return err
		}
		return tx.Outbox().MarkDeadLettered(ctx, "evt-published", 1, "ignored", memoryNow)
	}); err != nil {
		t.Fatalf("seed outbox error = %v", err)
	}

	var items []ports.OutboxMessage
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		list, err := tx.Outbox().ListDeadLettered(ctx, 10)
		items = list
		return err
	}); err != nil {
		t.Fatalf("ListDeadLettered() error = %v", err)
	}
	if len(items) != 2 || items[0].ID != "evt-dead-1" || items[1].ID != "evt-dead-2" {
		t.Fatalf("dead-lettered items = %+v", items)
	}
	if items[0].Attempts != 3 || items[0].LastError != "first failure" ||
		items[0].DeadLetteredAt == nil || !items[0].DeadLetteredAt.Equal(firstDead) {
		t.Fatalf("first dead-lettered item = %+v", items[0])
	}
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		list, err := tx.Outbox().ListDeadLettered(ctx, 1)
		items = list
		return err
	}); err != nil {
		t.Fatalf("ListDeadLettered(limit) error = %v", err)
	}
	if len(items) != 1 || items[0].ID != "evt-dead-1" {
		t.Fatalf("limited dead-lettered items = %+v", items)
	}

	requeuedAt := memoryNow.Add(time.Minute)
	var count int
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		n, err := tx.Outbox().RequeueDeadLettered(ctx, []string{"evt-dead-1", "evt-missing", "evt-published"}, requeuedAt)
		count = n
		return err
	}); err != nil {
		t.Fatalf("RequeueDeadLettered() error = %v", err)
	}
	if count != 1 {
		t.Fatalf("requeued = %d, want 1", count)
	}
	var due []ports.OutboxMessage
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		list, err := tx.Outbox().ListDue(ctx, requeuedAt, 10)
		due = list
		return err
	}); err != nil {
		t.Fatalf("ListDue() error = %v", err)
	}
	var restored *ports.OutboxMessage
	for i := range due {
		if due[i].ID == "evt-dead-1" {
			restored = &due[i]
		}
	}
	if restored == nil || restored.Attempts != 0 || restored.LastError != "" ||
		restored.DeadLetteredAt != nil || restored.NextAttemptAt == nil ||
		!restored.NextAttemptAt.Equal(requeuedAt) {
		t.Fatalf("restored message = %+v", restored)
	}
	if err := store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		n, err := tx.Outbox().RequeueDeadLettered(ctx, []string{"evt-dead-1"}, requeuedAt)
		count = n
		return err
	}); err != nil {
		t.Fatalf("second RequeueDeadLettered() error = %v", err)
	}
	if count != 0 {
		t.Fatalf("second requeued = %d, want 0", count)
	}
}
