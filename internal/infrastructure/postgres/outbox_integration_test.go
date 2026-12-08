// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/neopen/neoflow/internal/application/ports"
)

func TestOutboxRepositoryRetryIntegration(t *testing.T) {
	dsn := integrationDSN(t)
	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	transactor := NewTransactor(pool)
	messageID := uuid.NewString()

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM outbox_messages WHERE id = $1`, messageID)
		pool.Close()
	})

	now := time.Now().UTC()
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Outbox().Append(ctx, ports.OutboxMessage{
			ID: messageID, Type: "test.outbox", SubjectType: "test", SubjectID: messageID,
			OccurredAt: now, Payload: []byte(`{"ok":true}`),
		})
	}); err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	due := listDueOutbox(t, transactor, now)
	if len(due) != 1 || due[0].Attempts != 0 || due[0].NextAttemptAt != nil {
		t.Fatalf("initial due messages = %+v", due)
	}

	nextAttempt := now.Add(time.Minute)
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Outbox().MarkRetry(ctx, messageID, 1, nextAttempt, "transport unavailable")
	}); err != nil {
		t.Fatalf("MarkRetry() error = %v", err)
	}
	if due := listDueOutbox(t, transactor, now.Add(time.Second)); len(due) != 0 {
		t.Fatalf("future retry is due too early: %+v", due)
	}
	due = listDueOutbox(t, transactor, nextAttempt.Add(time.Second))
	if len(due) != 1 || due[0].Attempts != 1 || due[0].LastError != "transport unavailable" {
		t.Fatalf("retry message = %+v", due)
	}

	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Outbox().MarkDeadLettered(ctx, messageID, 2, "still unavailable", nextAttempt)
	}); err != nil {
		t.Fatalf("MarkDeadLettered() error = %v", err)
	}
	if due := listDueOutbox(t, transactor, nextAttempt.Add(time.Hour)); len(due) != 0 {
		t.Fatalf("dead-lettered message is still due: %+v", due)
	}

	var deadLettered bool
	if err := pool.QueryRow(ctx,
		`SELECT dead_lettered_at IS NOT NULL FROM outbox_messages WHERE id = $1`, messageID).Scan(&deadLettered); err != nil {
		t.Fatalf("query dead-letter flag: %v", err)
	}
	if !deadLettered {
		t.Fatal("dead_lettered_at was not persisted")
	}

	var deadLetteredItems []ports.OutboxMessage
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Outbox().ListDeadLettered(ctx, 100)
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.ID == messageID {
				deadLetteredItems = append(deadLetteredItems, item)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ListDeadLettered() error = %v", err)
	}
	if len(deadLetteredItems) != 1 || deadLetteredItems[0].Attempts != 2 ||
		deadLetteredItems[0].LastError != "still unavailable" {
		t.Fatalf("dead-lettered items = %+v", deadLetteredItems)
	}

	requeuedAt := nextAttempt.Add(2 * time.Hour)
	var requeued int
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		var err error
		requeued, err = store.Outbox().RequeueDeadLettered(ctx, []string{messageID}, requeuedAt)
		return err
	}); err != nil {
		t.Fatalf("RequeueDeadLettered() error = %v", err)
	}
	if requeued != 1 {
		t.Fatalf("requeued = %d, want 1", requeued)
	}
	due = listDueOutbox(t, transactor, requeuedAt)
	if len(due) != 1 || due[0].Attempts != 0 || due[0].LastError != "" ||
		due[0].DeadLetteredAt != nil {
		t.Fatalf("requeued message = %+v", due)
	}

	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		var err error
		requeued, err = store.Outbox().RequeueDeadLettered(ctx, []string{messageID}, requeuedAt)
		return err
	}); err != nil {
		t.Fatalf("second RequeueDeadLettered() error = %v", err)
	}
	if requeued != 0 {
		t.Fatalf("second requeued = %d, want 0", requeued)
	}
}

func listDueOutbox(t *testing.T, transactor *Transactor, now time.Time) []ports.OutboxMessage {
	t.Helper()
	var items []ports.OutboxMessage
	if err := transactor.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		due, err := store.Outbox().ListDue(ctx, now, 100)
		if err != nil {
			return err
		}
		for _, item := range due {
			if item.SubjectType == "test" {
				items = append(items, item)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ListDue() error = %v", err)
	}
	return items
}
