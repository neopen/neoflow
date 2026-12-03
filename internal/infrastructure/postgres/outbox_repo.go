// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
)

type outboxRepository struct {
	query querier
}

func (r *outboxRepository) Append(ctx context.Context, message ports.OutboxMessage) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO outbox_messages (id, type, topic, subject_type, subject_id, occurred_at, payload)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		message.ID, message.Type, message.Topic, message.SubjectType, message.SubjectID, message.OccurredAt, message.Payload)
	if err != nil {
		return fmt.Errorf("append outbox message %s: %w", message.ID, err)
	}
	return nil
}

func (r *outboxRepository) ListUnpublished(ctx context.Context, limit int) ([]ports.OutboxMessage, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, type, topic, subject_type, subject_id, occurred_at, payload
		 FROM outbox_messages
		 WHERE published_at IS NULL
		 ORDER BY occurred_at
		 LIMIT $1`,
		limit)
	if err != nil {
		return nil, fmt.Errorf("list unpublished outbox messages: %w", err)
	}
	defer rows.Close()

	var items []ports.OutboxMessage
	for rows.Next() {
		var message ports.OutboxMessage
		if err := rows.Scan(&message.ID, &message.Type, &message.Topic, &message.SubjectType,
			&message.SubjectID, &message.OccurredAt, &message.Payload); err != nil {
			return nil, fmt.Errorf("scan outbox message: %w", err)
		}
		items = append(items, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list unpublished outbox messages: %w", err)
	}
	return items, nil
}

func (r *outboxRepository) MarkPublished(ctx context.Context, id string, publishedAt time.Time) error {
	tag, err := r.query.Exec(ctx,
		`UPDATE outbox_messages SET published_at = $2 WHERE id = $1 AND published_at IS NULL`,
		id, publishedAt.UTC())
	if err != nil {
		return fmt.Errorf("mark outbox message %s published: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: outbox message %s", ports.ErrNotFound, id)
	}
	return nil
}
