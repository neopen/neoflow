// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package main 启动 NeoFlow 控制面服务，并提供数据库迁移命令。
//
// 官网: https://flow.helpenx.com
// GitHub: https://github.com/neopen/neoflow
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/neopen/neoflow/internal/app"
	"github.com/neopen/neoflow/internal/config"
	"github.com/neopen/neoflow/internal/infrastructure/postgres"
	"github.com/neopen/neoflow/internal/observability"
)

const (
	projectWebsite    = "https://flow.helpenx.com"
	projectRepository = "https://github.com/neopen/neoflow"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "neoflow:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	return runWithOutput(args, os.Stdout)
}

func runWithOutput(args []string, stdout io.Writer) error {
	command := "serve"
	if len(args) > 0 {
		command = args[0]
	}

	switch command {
	case "serve":
		return serve()
	case "migrate":
		return migrateDatabase()
	case "validate":
		return validateDefinition(stdout, args[1:])
	case "outbox":
		return outboxCommand(stdout, args[1:])
	case "help", "--help", "-h":
		return printUsage(stdout)
	default:
		return fmt.Errorf("unknown command %q; run \"neoflow help\" for usage", command)
	}
}

func printUsage(w io.Writer) error {
	_, err := fmt.Fprintf(w, `NeoFlow distributed workflow control plane

Usage:
  neoflow [serve]          Start the HTTP API and message consumers
  neoflow migrate          Apply PostgreSQL database migrations
  neoflow validate         Validate a workflow definition document
  neoflow outbox           Inspect or replay dead-lettered outbox messages
  neoflow help             Show this help

Project:
  Website: %s
  GitHub:  %s
`, projectWebsite, projectRepository)
	return err
}

func serve() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger, err := observability.NewLogger(os.Stdout, cfg.Log.Level, cfg.Environment)
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	application, err := app.New(ctx, cfg, logger)
	if err != nil {
		return err
	}
	return application.Run(ctx)
}

func migrateDatabase() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.Database.DSN == "" {
		return errors.New("database dsn is required; set NEOFLOW_DB_DSN or database.dsn")
	}

	logger, err := observability.NewLogger(os.Stdout, cfg.Log.Level, cfg.Environment)
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}

	if err := postgres.Migrate(cfg.Database.DSN); err != nil {
		return err
	}
	logger.Info("database migrated", "component", "migrations")
	return nil
}
