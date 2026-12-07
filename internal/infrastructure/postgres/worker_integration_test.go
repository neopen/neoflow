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
	"github.com/neopen/neoflow/internal/domain/registry"
)

func TestWorkerRepositoryIntegration(t *testing.T) {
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
	workerInstanceID := "worker-instance-" + uuid.NewString()
	registrationID := "registration-" + uuid.NewString()

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM worker_instances WHERE worker_instance_id = $1`, workerInstanceID)
		_, _ = pool.Exec(bg, `DELETE FROM inbox_messages WHERE message_id = $1`, "inbox-"+workerInstanceID)
		pool.Close()
	})

	instance, err := registry.Register(registry.RegisterParams{
		WorkerInstanceID:  workerInstanceID,
		NeoTaskInstanceID: "neotask-001",
		WorkerID:          "worker-001",
		RuntimeVersion:    "1.3.3",
		RegistrationID:    registrationID,
		RegistrationHash:  "hash-001",
		Advertisements:    json.RawMessage(`[{"advertisement_id":"advertisement-001"}]`),
		RegisteredAt:      now,
		ExpiresAt:         now.Add(10 * time.Minute),
		Now:               now,
	})
	if err != nil {
		t.Fatalf("registry.Register() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workers().Create(ctx, instance)
	}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	loaded, err := getWorker(t, transactor, workerInstanceID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if loaded.RegistrationHash != "hash-001" || loaded.Status != registry.StatusStarting {
		t.Fatalf("loaded = %+v", loaded)
	}
	if string(loaded.Advertisements) != `[{"advertisement_id": "advertisement-001"}]` {
		t.Fatalf("advertisements = %s", loaded.Advertisements)
	}

	byRegistration, err := getWorkerByRegistration(t, transactor, registrationID)
	if err != nil {
		t.Fatalf("GetByRegistration() error = %v", err)
	}
	if byRegistration.WorkerInstanceID != workerInstanceID {
		t.Fatalf("GetByRegistration().WorkerInstanceID = %q", byRegistration.WorkerInstanceID)
	}

	expectedRevision := loaded.Revision
	if _, err := loaded.ApplyHeartbeat(workerInstanceID, 2, registry.StatusReady, registry.HeartbeatLoad{}, now.Add(time.Minute), now.Add(time.Minute)); err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workers().Update(ctx, loaded, expectedRevision)
	}); err != nil {
		t.Fatalf("Update() error = %v", err)
	}

	updated, err := getWorker(t, transactor, workerInstanceID)
	if err != nil {
		t.Fatalf("Get() after update error = %v", err)
	}
	if updated.Sequence != 2 || updated.Status != registry.StatusReady || updated.Revision != 2 {
		t.Fatalf("updated = %+v", updated)
	}

	var expired []*registry.WorkerInstance
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Workers().ListExpiredActive(ctx, now.Add(11*time.Minute), 100)
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.WorkerInstanceID == workerInstanceID {
				expired = append(expired, item)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ListExpiredActive() error = %v", err)
	}
	if len(expired) != 1 {
		t.Fatalf("ListExpiredActive() = %+v", expired)
	}

	err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return store.Workers().Update(ctx, loaded, expectedRevision)
	})
	if !errors.Is(err, ports.ErrRevisionConflict) {
		t.Fatalf("stale Update() error = %v, want ErrRevisionConflict", err)
	}

	inboxMessageID := "inbox-" + workerInstanceID
	if err := transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if err := store.Inbox().MarkProcessed(ctx, inboxMessageID); err != nil {
			return err
		}
		seen, err := store.Inbox().Seen(ctx, inboxMessageID)
		if err != nil {
			return err
		}
		if !seen {
			t.Error("inbox message should be marked as seen")
		}
		return nil
	}); err != nil {
		t.Fatalf("inbox operations error = %v", err)
	}
}

func TestWorkerRepositoryCreatesUniqueRegistration(t *testing.T) {
	dsn := integrationDSN(t)
	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	transactor := NewTransactor(pool)
	now := time.Now().UTC()
	registrationID := "registration-" + uuid.NewString()
	firstID := "worker-instance-" + uuid.NewString()
	secondID := "worker-instance-" + uuid.NewString()

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = pool.Exec(bg, `DELETE FROM worker_instances WHERE worker_instance_id = ANY($1)`, []string{firstID, secondID})
		pool.Close()
	})

	for _, id := range []string{firstID, secondID} {
		instance, err := registry.Register(registry.RegisterParams{
			WorkerInstanceID:  id,
			NeoTaskInstanceID: "neotask-" + id,
			WorkerID:          "worker-" + id,
			RuntimeVersion:    "1.3.3",
			RegistrationID:    registrationID,
			RegistrationHash:  "hash",
			Advertisements:    json.RawMessage(`[{"advertisement_id":"a"}]`),
			RegisteredAt:      now,
			Now:               now,
		})
		if err != nil {
			t.Fatalf("registry.Register(%s) error = %v", id, err)
		}
		err = transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
			return store.Workers().Create(ctx, instance)
		})
		if id == firstID {
			if err != nil {
				t.Fatalf("first Create() error = %v", err)
			}
			continue
		}
		if !errors.Is(err, ports.ErrAlreadyExists) {
			t.Fatalf("duplicate registration Create() error = %v, want ErrAlreadyExists", err)
		}
	}
}

func getWorker(t *testing.T, tx ports.Transactor, workerInstanceID string) (*registry.WorkerInstance, error) {
	t.Helper()
	var result *registry.WorkerInstance
	err := tx.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		item, err := store.Workers().Get(ctx, workerInstanceID)
		if err != nil {
			return err
		}
		result = item
		return nil
	})
	return result, err
}

func getWorkerByRegistration(t *testing.T, tx ports.Transactor, registrationID string) (*registry.WorkerInstance, error) {
	t.Helper()
	var result *registry.WorkerInstance
	err := tx.WithinTx(context.Background(), func(ctx context.Context, store ports.Store) error {
		item, err := store.Workers().GetByRegistration(ctx, registrationID)
		if err != nil {
			return err
		}
		result = item
		return nil
	})
	return result, err
}
