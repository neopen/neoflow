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
