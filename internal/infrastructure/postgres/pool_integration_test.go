// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"os"
	"testing"
	"time"
)

// integrationDSN 返回集成测试连接串；未配置时跳过，保证无数据库环境可正常跑单测。
func integrationDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("NEOFLOW_TEST_DSN")
	if dsn == "" {
		t.Skip("NEOFLOW_TEST_DSN not set; skipping PostgreSQL integration test")
	}
	return dsn
}

func TestNewPoolIntegration(t *testing.T) {
	dsn := integrationDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 4, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(pool.Close)

	var one int
	if err := pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		t.Fatalf("query SELECT 1: %v", err)
	}
	if one != 1 {
		t.Fatalf("SELECT 1 = %d, want 1", one)
	}
}

func TestPoolCheckerIntegration(t *testing.T) {
	dsn := integrationDSN(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := NewPool(ctx, dsn, 2, 5*time.Second)
	if err != nil {
		t.Fatalf("NewPool() error = %v", err)
	}
	t.Cleanup(pool.Close)

	checker := NewPoolChecker(pool)
	if got := checker.Name(); got != "database" {
		t.Fatalf("Name() = %q, want %q", got, "database")
	}
	if err := checker.Check(ctx); err != nil {
		t.Fatalf("Check() error = %v", err)
	}
}

func TestNewPoolRejectsUnreachableDSN(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 127.0.0.1:1 上没有数据库，用于验证启动期连接失败会返回错误而非静默成功。
	_, err := NewPool(ctx, "postgres://neoflow:neoflow@127.0.0.1:1/neoflow?sslmode=disable&connect_timeout=1", 1, 2*time.Second)
	if err == nil {
		t.Fatal("NewPool() error = nil, want connection failure")
	}
}
