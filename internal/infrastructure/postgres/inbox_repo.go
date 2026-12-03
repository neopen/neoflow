// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"fmt"
)

type inboxRepository struct {
	query querier
}

func (r *inboxRepository) Seen(ctx context.Context, messageID string) (bool, error) {
	var seen bool
	if err := r.query.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM inbox_messages WHERE message_id = $1)`,
		messageID).Scan(&seen); err != nil {
		return false, fmt.Errorf("check inbox message %s: %w", messageID, err)
	}
	return seen, nil
}

func (r *inboxRepository) MarkProcessed(ctx context.Context, messageID string) error {
	if _, err := r.query.Exec(ctx,
		`INSERT INTO inbox_messages (message_id) VALUES ($1) ON CONFLICT (message_id) DO NOTHING`,
		messageID); err != nil {
		return fmt.Errorf("mark inbox message %s: %w", messageID, err)
	}
	return nil
}
