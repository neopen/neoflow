// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

func TestWorkflowRepositoryIntegration(t *testing.T) {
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
	item, err := workflow.New(workflow.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, Name: "repo-check", DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("workflow.New() error = %v", err)
	}

	outboxID := uuid.NewString()
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM outbox_messages WHERE id = $1`, outboxID)
		_, _ = pool.Exec(bg, `DELETE FROM workflows WHERE tenant_id = $1`, tenantID)
		pool.Close()
	})

	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workflows().Create(ctx, item)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workflows().Create(ctx, item)
	})
	if !errors.Is(err, ports.ErrAlreadyExists) {
		t.Fatalf("duplicate Create() error = %v, want ErrAlreadyExists", err)
	}

	var loaded *workflow.Workflow
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		var getErr error
		loaded, getErr = store.Workflows().Get(ctx, tenantID, item.ID)
		return getErr
	}); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.Name != item.Name || loaded.Status != workflow.StatusDraft || loaded.Revision != 1 {
		t.Fatalf("loaded = %+v, want draft revision 1", loaded)
	}

	updated := loaded.Clone()
	if err := updated.TransitionTo(workflow.StatusReady, now.Add(time.Second)); err != nil {
		t.Fatalf("TransitionTo() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workflows().Update(ctx, updated, loaded.Revision)
	}); err != nil {
		t.Fatalf("Update() error = %v", err)
	}

	var reloaded *workflow.Workflow
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		var getErr error
		reloaded, getErr = store.Workflows().Get(ctx, tenantID, item.ID)
		return getErr
	}); err != nil {
		t.Fatalf("reload error = %v", err)
	}
	if reloaded.Status != workflow.StatusReady || reloaded.Revision != 2 {
		t.Fatalf("reloaded = %+v, want READY revision 2", reloaded)
	}

	stale := loaded.Clone()
	if err := stale.TransitionTo(workflow.StatusCancelled, now.Add(2*time.Second)); err != nil {
		t.Fatalf("TransitionTo() error = %v", err)
	}
	err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workflows().Update(ctx, stale, loaded.Revision)
	})
	if !errors.Is(err, ports.ErrRevisionConflict) {
		t.Fatalf("stale Update() error = %v, want ErrRevisionConflict", err)
	}

	err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		_, getErr := store.Workflows().Get(ctx, tenantID, uuid.NewString())
		return getErr
	})
	if !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing Get() error = %v, want ErrNotFound", err)
	}

	abortErr := errors.New("abort")
	ghost, err := workflow.New(workflow.NewParams{
		ID: uuid.NewString(), TenantID: tenantID, Name: "ghost", DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("workflow.New() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if createErr := store.Workflows().Create(ctx, ghost); createErr != nil {
			return createErr
		}
		return abortErr
	}); !errors.Is(err, abortErr) {
		t.Fatalf("WithinTx() error = %v, want abort", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		_, getErr := store.Workflows().Get(ctx, tenantID, ghost.ID)
		return getErr
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("rolled back workflow visible, error = %v", err)
	}

	message := ports.OutboxMessage{
		ID: outboxID, Type: "workflow.created", SubjectType: "workflow",
		SubjectID: item.ID, OccurredAt: now, Payload: json.RawMessage(`{"status":"DRAFT"}`),
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Outbox().Append(ctx, message)
	}); err != nil {
		t.Fatalf("Append() error = %v", err)
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE id = $1`, outboxID).Scan(&count); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if count != 1 {
		t.Fatalf("outbox count = %d, want 1", count)
	}

	rolledBackID := uuid.NewString()
	rolledBack := ports.OutboxMessage{
		ID: rolledBackID, Type: "workflow.created", SubjectType: "workflow",
		SubjectID: item.ID, OccurredAt: now, Payload: json.RawMessage(`{}`),
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if appendErr := store.Outbox().Append(ctx, rolledBack); appendErr != nil {
			return appendErr
		}
		return abortErr
	}); !errors.Is(err, abortErr) {
		t.Fatalf("WithinTx() error = %v, want abort", err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE id = $1`, rolledBackID).Scan(&count); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if count != 0 {
		t.Fatalf("rolled back outbox count = %d, want 0", count)
	}
}
