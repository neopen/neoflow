package postgres

import (
	"context"
	"testing"
	"time"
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

	for _, table := range []string{"workflows", "outbox_messages", "inbox_messages"} {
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
}
