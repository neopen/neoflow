// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package outboxapp 将事务性 Outbox 投递到传输层。
package outboxapp

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/platform/metrics"
	"github.com/neopen/neoflow/internal/protocol"
)

const (
	defaultBatch       = 100
	defaultMaxAttempts = 5
	defaultBaseBackoff = time.Second
	maxBackoff         = 5 * time.Minute
)

// Publisher 按至少一次语义投递未发布事件。
type Publisher struct {
	tx          ports.Transactor
	transport   ports.Transport
	clock       ports.Clock
	batch       int
	maxAttempts int
	baseBackoff time.Duration
	metrics     *metrics.Registry
}

// NewPublisher 构造 Outbox 投递器。
func NewPublisher(tx ports.Transactor, transport ports.Transport, clock ports.Clock, batch int) (*Publisher, error) {
	if tx == nil || transport == nil || clock == nil {
		return nil, errors.New("outbox publisher: dependencies must not be nil")
	}
	if batch <= 0 {
		batch = defaultBatch
	}
	return &Publisher{
		tx:          tx,
		transport:   transport,
		clock:       clock,
		batch:       batch,
		maxAttempts: defaultMaxAttempts,
		baseBackoff: defaultBaseBackoff,
	}, nil
}

// WithRetry 覆盖默认重试次数与基础退避；非法值保留默认。
func (p *Publisher) WithRetry(maxAttempts int, baseBackoff time.Duration) *Publisher {
	if maxAttempts > 0 {
		p.maxAttempts = maxAttempts
	}
	if baseBackoff > 0 {
		p.baseBackoff = baseBackoff
	}
	return p
}

// WithMetrics 注入共享指标注册表；未注入时不记录指标。
func (p *Publisher) WithMetrics(registry *metrics.Registry) *Publisher {
	p.metrics = registry
	return p
}

// PublishOnce 投递一批到期事件；单条失败会安排退避或进入死信，不阻塞同批其他消息。
func (p *Publisher) PublishOnce(ctx context.Context) (int, error) {
	now := p.clock.Now().UTC()
	var messages []ports.OutboxMessage
	if err := p.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		items, err := store.Outbox().ListDue(ctx, now, p.batch)
		if err != nil {
			return err
		}
		messages = items
		return nil
	}); err != nil {
		return 0, fmt.Errorf("load outbox messages: %w", err)
	}

	published := 0
	var firstErr error
	for _, message := range messages {
		topic := message.Topic
		if topic == "" {
			topic = protocol.TopicWorkflowEventsOut
		}
		if p.metrics != nil {
			p.metrics.OutboxPublishAttempts.Inc()
		}
		publishErr := p.transport.Publish(ctx, topic, ports.Envelope{
			MessageID: message.ID,
			Type:      message.Type,
			Subject:   message.SubjectID,
			Payload:   message.Payload,
		})
		if publishErr != nil {
			attempts := message.Attempts + 1
			if firstErr == nil {
				firstErr = fmt.Errorf("publish outbox message %s: %w", message.ID, publishErr)
			}
			if attempts >= p.maxAttempts {
				if err := p.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
					return store.Outbox().MarkDeadLettered(ctx, message.ID, attempts, publishErr.Error(), now)
				}); err != nil {
					return published, fmt.Errorf("dead-letter outbox message %s: %w", message.ID, err)
				}
				if p.metrics != nil {
					p.metrics.OutboxPublishDeadLettered.Inc()
				}
				continue
			}
			nextAttempt := now.Add(p.backoff(attempts))
			if err := p.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
				return store.Outbox().MarkRetry(ctx, message.ID, attempts, nextAttempt, publishErr.Error())
			}); err != nil {
				return published, fmt.Errorf("schedule outbox message %s retry: %w", message.ID, err)
			}
			if p.metrics != nil {
				p.metrics.OutboxPublishRetries.Inc()
			}
			continue
		}
		if err := p.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
			return store.Outbox().MarkPublished(ctx, message.ID, now)
		}); err != nil {
			return published, fmt.Errorf("mark outbox message %s published: %w", message.ID, err)
		}
		if p.metrics != nil {
			p.metrics.OutboxPublishSucceeded.Inc()
		}
		published++
	}
	return published, firstErr
}

func (p *Publisher) backoff(attempts int) time.Duration {
	if attempts <= 1 {
		return p.baseBackoff
	}
	delay := p.baseBackoff
	for i := 1; i < attempts; i++ {
		if delay >= maxBackoff/2 {
			return maxBackoff
		}
		delay *= 2
	}
	if delay > maxBackoff {
		return maxBackoff
	}
	return delay
}
