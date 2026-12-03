// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package workflowapp

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/infrastructure/postgres"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
)

func TestServiceRestartRecoveryIntegration(t *testing.T) {
	dsn := os.Getenv("NEOFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("NEOFLOW_TEST_DSN not set; skipping PostgreSQL integration test")
	}
	if err := postgres.Migrate(dsn); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	openService := func() (*Service, *pgxpool.Pool, error) {
		pool, err := postgres.NewPool(ctx, dsn, 4, 5*time.Second)
		if err != nil {
			return nil, nil, err
		}
		service, err := NewService(postgres.NewTransactor(pool), idgen.UUIDv7{}, clock.System{})
		if err != nil {
			pool.Close()
			return nil, nil, err
		}
		return service, pool, nil
	}

	first, firstPool, err := openService()
	if err != nil {
		t.Fatalf("open first service: %v", err)
	}
	created, err := first.Create(ctx, CreateInput{TenantID: uuid.NewString(), Document: documentWithVersion(1)})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	firstPool.Close()

	// 连接池关闭模拟进程重启；后续服务只能通过 PostgreSQL 恢复状态。
	second, secondPool, err := openService()
	if err != nil {
		t.Fatalf("open second service: %v", err)
	}
	reloaded, err := second.Get(ctx, created.TenantID, created.ID)
	if err != nil {
		t.Fatalf("Get() after restart error = %v", err)
	}
	if reloaded.Status != workflow.StatusReady || reloaded.Revision != 2 || reloaded.DefinitionVersion != "1" {
		t.Fatalf("reloaded = %+v, want READY revision 2 version 1", reloaded)
	}

	snapshot, err := second.GetDefinition(ctx, created.TenantID, created.ID, 1)
	if err != nil {
		t.Fatalf("GetDefinition() after restart error = %v", err)
	}
	if snapshot.Name != "pipeline" || len(snapshot.Nodes) != 2 || len(snapshot.Edges) != 3 {
		t.Fatalf("unexpected restored definition: %+v", snapshot)
	}

	published, err := second.PublishDefinition(ctx, created.TenantID, created.ID, documentWithVersion(2))
	if err != nil {
		t.Fatalf("PublishDefinition() after restart error = %v", err)
	}
	if published.DefinitionVersion != "2" || published.Revision != 3 {
		t.Fatalf("published = %+v, want version 2 revision 3", published)
	}
	secondPool.Close()

	third, thirdPool, err := openService()
	if err != nil {
		t.Fatalf("open third service: %v", err)
	}
	for _, version := range []uint64{1, 2} {
		if _, err := third.GetDefinition(ctx, created.TenantID, created.ID, version); err != nil {
			t.Fatalf("GetDefinition(version %d) after second restart error = %v", version, err)
		}
	}

	t.Cleanup(func() {
		bg := context.Background()
		_, _ = thirdPool.Exec(bg, `DELETE FROM outbox_messages WHERE subject_id = $1`, created.ID)
		_, _ = thirdPool.Exec(bg, `DELETE FROM node_dependencies WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = thirdPool.Exec(bg, `DELETE FROM workflow_nodes WHERE workflow_version_id IN
			(SELECT id FROM workflow_versions WHERE workflow_id = $1)`, created.ID)
		_, _ = thirdPool.Exec(bg, `DELETE FROM workflow_versions WHERE workflow_id = $1`, created.ID)
		_, _ = thirdPool.Exec(bg, `DELETE FROM workflows WHERE id = $1`, created.ID)
		thirdPool.Close()
	})
}
