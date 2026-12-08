// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/config"
	"github.com/neopen/neoflow/internal/infrastructure/postgres"
)

const (
	defaultOutboxLimit = 100
	maxOutboxLimit     = 10000
	outboxTimeout      = 30 * time.Second
)

func outboxCommand(stdout io.Writer, args []string) error {
	if len(args) == 0 {
		return errors.New("outbox requires a subcommand: list, replay")
	}
	switch args[0] {
	case "list":
		return outboxList(stdout, args[1:])
	case "replay":
		return outboxReplay(stdout, args[1:])
	default:
		return fmt.Errorf("unknown outbox subcommand %q; supported: list, replay", args[0])
	}
}

func outboxList(stdout io.Writer, args []string) error {
	flags := flag.NewFlagSet("outbox list", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	limit := flags.Int("limit", defaultOutboxLimit, "maximum number of dead-lettered messages")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if err := validateOutboxLimit(*limit); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), outboxTimeout)
	defer cancel()
	return withOutboxStore(ctx, func(_ context.Context, store ports.Store) error {
		items, err := store.Outbox().ListDeadLettered(ctx, *limit)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			_, err := fmt.Fprintln(stdout, "no dead-lettered messages")
			return err
		}
		writer := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		if _, err := fmt.Fprintln(writer, "ID\tTYPE\tTOPIC\tSUBJECT\tATTEMPTS\tDEAD_LETTERED_AT\tLAST_ERROR"); err != nil {
			return err
		}
		for _, item := range items {
			deadAt := ""
			if item.DeadLetteredAt != nil {
				deadAt = item.DeadLetteredAt.UTC().Format(time.RFC3339)
			}
			if _, err := fmt.Fprintf(writer, "%s\t%s\t%s\t%s\t%d\t%s\t%s\n",
				item.ID, item.Type, item.Topic, item.SubjectID, item.Attempts, deadAt, item.LastError); err != nil {
				return err
			}
		}
		return writer.Flush()
	})
}

func outboxReplay(stdout io.Writer, args []string) error {
	flags := flag.NewFlagSet("outbox replay", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	ids := flags.String("ids", "", "comma-separated message ids to requeue")
	all := flags.Bool("all", false, "requeue all dead-lettered messages up to --limit")
	limit := flags.Int("limit", defaultOutboxLimit, "maximum number of messages when --all is set")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(flags.Args(), " "))
	}
	if err := validateOutboxLimit(*limit); err != nil {
		return err
	}
	selected, err := parseOutboxIDs(*ids)
	if err != nil {
		return err
	}
	if *all && len(selected) > 0 {
		return errors.New("--all and --ids are mutually exclusive")
	}
	if !*all && len(selected) == 0 {
		return errors.New("outbox replay requires --ids or --all")
	}

	ctx, cancel := context.WithTimeout(context.Background(), outboxTimeout)
	defer cancel()
	return withOutboxStore(ctx, func(_ context.Context, store ports.Store) error {
		if *all {
			items, err := store.Outbox().ListDeadLettered(ctx, *limit)
			if err != nil {
				return err
			}
			selected = make([]string, 0, len(items))
			for _, item := range items {
				selected = append(selected, item.ID)
			}
		}
		requeued, err := store.Outbox().RequeueDeadLettered(ctx, selected, time.Now().UTC())
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "requeued %d dead-lettered message(s)\n", requeued)
		return err
	})
}

func parseOutboxIDs(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	seen := make(map[string]struct{})
	ids := make([]string, 0)
	for _, part := range strings.Split(raw, ",") {
		id := strings.TrimSpace(part)
		if id == "" {
			return nil, errors.New("--ids contains an empty message id")
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids, nil
}

func validateOutboxLimit(limit int) error {
	if limit <= 0 || limit > maxOutboxLimit {
		return fmt.Errorf("--limit must be between 1 and %d", maxOutboxLimit)
	}
	return nil
}

func withOutboxStore(ctx context.Context, fn func(context.Context, ports.Store) error) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if cfg.Database.DSN == "" {
		return errors.New("database dsn is required; set NEOFLOW_DB_DSN or database.dsn")
	}
	pool, err := postgres.NewPool(ctx, cfg.Database.DSN, 2, 5*time.Second)
	if err != nil {
		return err
	}
	defer pool.Close()
	transactor := postgres.NewTransactor(pool)
	return transactor.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		return fn(ctx, store)
	})
}
