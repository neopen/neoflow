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

func (r *outboxRepository) ListDue(ctx context.Context, now time.Time, limit int) ([]ports.OutboxMessage, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, type, topic, subject_type, subject_id, occurred_at, payload,
		        attempts, next_attempt_at, last_error, dead_lettered_at
		 FROM outbox_messages
		 WHERE published_at IS NULL
		   AND dead_lettered_at IS NULL
		   AND (next_attempt_at IS NULL OR next_attempt_at <= $1)
		 ORDER BY occurred_at
		 LIMIT $2`,
		now.UTC(), limit)
	if err != nil {
		return nil, fmt.Errorf("list due outbox messages: %w", err)
	}
	defer rows.Close()

	var items []ports.OutboxMessage
	for rows.Next() {
		var message ports.OutboxMessage
		if err := rows.Scan(&message.ID, &message.Type, &message.Topic, &message.SubjectType,
			&message.SubjectID, &message.OccurredAt, &message.Payload,
			&message.Attempts, &message.NextAttemptAt, &message.LastError, &message.DeadLetteredAt); err != nil {
			return nil, fmt.Errorf("scan outbox message: %w", err)
		}
		items = append(items, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list due outbox messages: %w", err)
	}
	return items, nil
}

func (r *outboxRepository) MarkPublished(ctx context.Context, id string, publishedAt time.Time) error {
	_, err := r.query.Exec(ctx,
		`UPDATE outbox_messages SET published_at = $2, next_attempt_at = NULL
		 WHERE id = $1 AND published_at IS NULL AND dead_lettered_at IS NULL`,
		id, publishedAt.UTC())
	if err != nil {
		return fmt.Errorf("mark outbox message %s published: %w", id, err)
	}
	// 零行表示已被其他投递器标记或清理；至少一次语义下视为成功。
	return nil
}

func (r *outboxRepository) MarkRetry(ctx context.Context, id string, attempts int, nextAttemptAt time.Time, lastError string) error {
	_, err := r.query.Exec(ctx,
		`UPDATE outbox_messages
		 SET attempts = $2, next_attempt_at = $3, last_error = $4
		 WHERE id = $1 AND published_at IS NULL AND dead_lettered_at IS NULL`,
		id, attempts, nextAttemptAt.UTC(), lastError)
	if err != nil {
		return fmt.Errorf("schedule outbox message %s retry: %w", id, err)
	}
	return nil
}

func (r *outboxRepository) MarkDeadLettered(ctx context.Context, id string, attempts int, lastError string, at time.Time) error {
	_, err := r.query.Exec(ctx,
		`UPDATE outbox_messages
		 SET attempts = $2, last_error = $3, dead_lettered_at = $4
		 WHERE id = $1 AND published_at IS NULL AND dead_lettered_at IS NULL`,
		id, attempts, lastError, at.UTC())
	if err != nil {
		return fmt.Errorf("dead-letter outbox message %s: %w", id, err)
	}
	return nil
}

func (r *outboxRepository) ListDeadLettered(ctx context.Context, limit int) ([]ports.OutboxMessage, error) {
	rows, err := r.query.Query(ctx,
		`SELECT id, type, topic, subject_type, subject_id, occurred_at, payload,
		        attempts, next_attempt_at, last_error, dead_lettered_at
		 FROM outbox_messages
		 WHERE published_at IS NULL AND dead_lettered_at IS NOT NULL
		 ORDER BY dead_lettered_at, id
		 LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead-lettered outbox messages: %w", err)
	}
	defer rows.Close()

	var items []ports.OutboxMessage
	for rows.Next() {
		var message ports.OutboxMessage
		if err := rows.Scan(&message.ID, &message.Type, &message.Topic, &message.SubjectType,
			&message.SubjectID, &message.OccurredAt, &message.Payload,
			&message.Attempts, &message.NextAttemptAt, &message.LastError, &message.DeadLetteredAt); err != nil {
			return nil, fmt.Errorf("scan dead-lettered outbox message: %w", err)
		}
		items = append(items, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list dead-lettered outbox messages: %w", err)
	}
	return items, nil
}

func (r *outboxRepository) RequeueDeadLettered(ctx context.Context, ids []string, now time.Time) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := r.query.Exec(ctx,
		`UPDATE outbox_messages
		 SET attempts = 0, next_attempt_at = $2, last_error = '', dead_lettered_at = NULL
		 WHERE id = ANY($1) AND published_at IS NULL AND dead_lettered_at IS NOT NULL`,
		ids, now.UTC())
	if err != nil {
		return 0, fmt.Errorf("requeue dead-lettered outbox messages: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
