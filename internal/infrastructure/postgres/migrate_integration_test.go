// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestMigrateIntegration(t *testing.T) {
	dsn := integrationDSN(t)

	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	// 已是最新版本时重复执行必须幂等。
	if err := Migrate(dsn); err != nil {
		t.Fatalf("second Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	defer pool.Close()

	for _, table := range []string{
		"workflows",
		"workflow_versions",
		"workflow_nodes",
		"node_dependencies",
		"outbox_messages",
		"inbox_messages",
		"worker_instances",
		"workflow_runs",
		"node_executions",
		"assignments",
		"leases",
		"fencing_counters",
		"control_requests",
		"execution_checkpoints",
		"recovery_records",
		"lease_renewals",
	} {
		var exists bool
		err := pool.QueryRow(ctx,
			`SELECT EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = current_schema() AND table_name = $1
			)`, table).Scan(&exists)
		if err != nil {
			t.Fatalf("check table %s: %v", table, err)
		}
		if !exists {
			t.Fatalf("table %s does not exist after migration", table)
		}
	}

	for _, column := range []string{"attempts", "next_attempt_at", "last_error", "dead_lettered_at"} {
		var exists bool
		err := pool.QueryRow(ctx,
			`SELECT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = current_schema() AND table_name = 'outbox_messages' AND column_name = $1
			)`, column).Scan(&exists)
		if err != nil {
			t.Fatalf("check outbox column %s: %v", column, err)
		}
		if !exists {
			t.Fatalf("outbox_messages column %s does not exist after migration", column)
		}
	}

	var startedAtExists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = 'node_executions' AND column_name = 'started_at'
		)`).Scan(&startedAtExists); err != nil {
		t.Fatalf("check node started_at column: %v", err)
	}
	if !startedAtExists {
		t.Fatal("node_executions column started_at does not exist after migration")
	}

	var controlDeadlineExists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = 'control_requests' AND column_name = 'apply_deadline_at'
		)`).Scan(&controlDeadlineExists); err != nil {
		t.Fatalf("check control apply_deadline_at column: %v", err)
	}
	if !controlDeadlineExists {
		t.Fatal("control_requests column apply_deadline_at does not exist after migration")
	}

	for _, column := range []string{"status", "superseded_by", "updated_at"} {
		var exists bool
		err := pool.QueryRow(ctx,
			`SELECT EXISTS (
				SELECT 1 FROM information_schema.columns
				WHERE table_schema = current_schema() AND table_name = 'execution_checkpoints' AND column_name = $1
			)`, column).Scan(&exists)
		if err != nil {
			t.Fatalf("check execution_checkpoints column %s: %v", column, err)
		}
		if !exists {
			t.Fatalf("execution_checkpoints column %s does not exist after migration", column)
		}
	}
}

func TestSchemaConstraintsIntegration(t *testing.T) {
	dsn := integrationDSN(t)
	if err := Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 1, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	defer pool.Close()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin transaction: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := time.Now().UTC()
	workflowID := uuid.NewString()
	if _, err := tx.Exec(ctx,
		`INSERT INTO workflows (id, tenant_id, name, definition_version, status, revision, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $7)`,
		workflowID, "tenant-a", "constraint-check", "1", "DRAFT", 1, now); err != nil {
		t.Fatalf("insert workflow: %v", err)
	}

	versionID := uuid.NewString()
	if _, err := tx.Exec(ctx,
		`INSERT INTO workflow_versions (id, workflow_id, version, name, created_at) VALUES ($1, $2, 1, $3, $4)`,
		versionID, workflowID, "constraint-check", now); err != nil {
		t.Fatalf("insert workflow version: %v", err)
	}

	expectViolation := func(query string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(ctx, "SAVEPOINT constraint_check"); err != nil {
			t.Fatalf("create savepoint: %v", err)
		}
		if _, err := tx.Exec(ctx, query, args...); err == nil {
			t.Fatal("statement succeeded, want constraint violation")
		}
		if _, err := tx.Exec(ctx, "ROLLBACK TO SAVEPOINT constraint_check"); err != nil {
			t.Fatalf("rollback to savepoint: %v", err)
		}
	}

	// 同一 workflow 的版本号必须唯一。
	expectViolation(
		`INSERT INTO workflow_versions (id, workflow_id, version, name, created_at) VALUES ($1, $2, 1, $3, $4)`,
		uuid.NewString(), workflowID, "duplicate", now)

	// 依赖边禁止自环。
	expectViolation(
		`INSERT INTO node_dependencies (workflow_version_id, from_node_id, to_node_id) VALUES ($1, 'a', 'a')`,
		versionID)
}
