// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

func TestDefinitionRepositoryIntegration(t *testing.T) {
	dsn := integrationDSN(t)
	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 4, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}

	transactor := NewTransactor(pool)
	now := time.Now().UTC()
	tenantID := uuid.NewString()
	workflowID := uuid.NewString()

	item, err := workflow.New(workflow.NewParams{
		ID: workflowID, TenantID: tenantID, Name: "definition-check", DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("workflow.New() error = %v", err)
	}

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM node_dependencies WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, workflowID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_nodes WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, workflowID)
		_, _ = pool.Exec(bg, `DELETE FROM workflow_versions WHERE workflow_id = $1`, workflowID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, workflowID)
		pool.Close()
	})

	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workflows().Create(ctx, item)
	}); err != nil {
		t.Fatalf("create workflow error = %v", err)
	}

	definition := ports.Definition{
		ID:         uuid.NewString(),
		WorkflowID: workflowID,
		Version:    1,
		Name:       "definition-check",
		Nodes: []dag.Node{
			{ID: "a", TaskType: "noop", Join: dag.JoinAll},
			{ID: "b", TaskType: "noop", Agent: "agent-1"},
		},
		Edges: []dag.Edge{
			{From: dag.StartNodeID, To: "a"},
			{From: "a", To: "b"},
			{From: "b", To: dag.EndNodeID},
		},
		CreatedAt: now,
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Definitions().Create(ctx, definition)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		dup := definition
		dup.ID = uuid.NewString()
		return store.Definitions().Create(ctx, dup)
	})
	if !errors.Is(err, ports.ErrAlreadyExists) {
		t.Fatalf("duplicate Create() error = %v, want ErrAlreadyExists", err)
	}

	loaded, err := getDefinition(t, transactor, workflowID, 1)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.ID != definition.ID || loaded.Name != definition.Name {
		t.Fatalf("loaded = %+v, want %+v", loaded, definition)
	}
	if len(loaded.Nodes) != 2 || loaded.Nodes[0].ID != "a" || loaded.Nodes[1].Agent != "agent-1" {
		t.Fatalf("loaded nodes = %+v", loaded.Nodes)
	}
	if loaded.Nodes[0].Join != dag.JoinAll {
		t.Fatalf("loaded join = %q, want %q", loaded.Nodes[0].Join, dag.JoinAll)
	}
	if loaded.Nodes[0].MaxAttempts != dag.DefaultMaxAttempts {
		t.Fatalf("loaded max attempts = %d, want %d", loaded.Nodes[0].MaxAttempts, dag.DefaultMaxAttempts)
	}
	if len(loaded.Edges) != 3 || loaded.Edges[0].From != dag.StartNodeID || loaded.Edges[2].To != dag.EndNodeID {
		t.Fatalf("loaded edges = %+v", loaded.Edges)
	}

	if _, err := getDefinition(t, transactor, workflowID, 2); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing Get() error = %v, want ErrNotFound", err)
	}

	orphan := definition
	orphan.ID = uuid.NewString()
	orphan.WorkflowID = uuid.NewString()
	orphan.Version = 1
	err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Definitions().Create(ctx, orphan)
	})
	if !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("orphan Create() error = %v, want ErrNotFound", err)
	}

	abortErr := errors.New("abort")
	rolledBack := definition
	rolledBack.ID = uuid.NewString()
	rolledBack.Version = 2
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if createErr := store.Definitions().Create(ctx, rolledBack); createErr != nil {
			return createErr
		}
		return abortErr
	}); !errors.Is(err, abortErr) {
		t.Fatalf("WithinTx() error = %v, want abort", err)
	}
	if _, err := getDefinition(t, transactor, workflowID, 2); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("rolled back definition visible, error = %v", err)
	}
}

func getDefinition(t *testing.T, transactor *Transactor, workflowID string, version uint64) (ports.Definition, error) {
	t.Helper()
	var result ports.Definition
	err := transactor.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		item, err := store.Definitions().Get(ctx, workflowID, version)
		if err != nil {
			return err
		}
		result = item
		return nil
	})
	return result, err
}
