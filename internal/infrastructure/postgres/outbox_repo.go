// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"fmt"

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
