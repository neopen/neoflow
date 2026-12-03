// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package outboxapp 将事务性 Outbox 投递到传输层。
package outboxapp

import (
	"context"
	"errors"
	"fmt"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/protocol"
)

const defaultBatch = 100

// Publisher 按至少一次语义投递未发布事件。
type Publisher struct {
	tx        ports.Transactor
	transport ports.Transport
	clock     ports.Clock
	batch     int
}

// NewPublisher 构造 Outbox 投递器。
func NewPublisher(tx ports.Transactor, transport ports.Transport, clock ports.Clock, batch int) (*Publisher, error) {
	if tx == nil || transport == nil || clock == nil {
		return nil, errors.New("outbox publisher: dependencies must not be nil")
	}
	if batch <= 0 {
		batch = defaultBatch
	}
	return &Publisher{tx: tx, transport: transport, clock: clock, batch: batch}, nil
}

// PublishOnce 投递一批未发布事件；单条成功后立即标记，失败保留待重试。
func (p *Publisher) PublishOnce(ctx context.Context) (int, error) {
	var messages []ports.OutboxMessage
	if err := p.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Outbox().ListUnpublished(ctx, p.batch)
		if err != nil {
			return err
		}
		messages = items
		return nil
	}); err != nil {
		return 0, fmt.Errorf("load outbox messages: %w", err)
	}

	published := 0
	for _, message := range messages {
		topic := message.Topic
		if topic == "" {
			topic = protocol.TopicWorkflowEventsOut
		}
		if err := p.transport.Publish(ctx, topic, ports.Envelope{
			MessageID: message.ID,
			Type:      message.Type,
			Subject:   message.SubjectID,
			Payload:   message.Payload,
		}); err != nil {
			return published, fmt.Errorf("publish outbox message %s: %w", message.ID, err)
		}
		if err := p.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
			return store.Outbox().MarkPublished(ctx, message.ID, p.clock.Now())
		}); err != nil {
			return published, fmt.Errorf("mark outbox message %s published: %w", message.ID, err)
		}
		published++
	}
	return published, nil
}
