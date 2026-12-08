// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package outboxapp

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/metrics"
	"github.com/neopen/neoflow/internal/protocol"
)

type publishedEnvelope struct {
	topic    string
	envelope ports.Envelope
}

type stubClock struct {
	now time.Time
}

func (c *stubClock) Now() time.Time { return c.now }

func (c *stubClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

type stubTransport struct {
	mu         sync.Mutex
	published  []publishedEnvelope
	failOnce   bool
	failAlways bool
}

func (s *stubTransport) Publish(_ context.Context, topic string, envelope ports.Envelope) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failAlways {
		return errors.New("transport unavailable")
	}
	if s.failOnce {
		s.failOnce = false
		return errors.New("transport unavailable")
	}
	s.published = append(s.published, publishedEnvelope{topic: topic, envelope: envelope})
	return nil
}

func (s *stubTransport) Subscribe(context.Context, ports.Subscription, ports.Handler) error {
	return nil
}

func (s *stubTransport) Capabilities() ports.Capabilities {
	return ports.Capabilities{Ordering: "none", Delivery: "at-least-once"}
}

func (s *stubTransport) Close(context.Context) error { return nil }

func TestPublishOnce(t *testing.T) {
	store := memory.NewStore()
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		if err := tx.Outbox().Append(ctx, ports.OutboxMessage{
			ID: "message-1", Type: protocol.TypeExecutionAssign,
			Topic:       protocol.TopicExecutionAssignPrefix + "worker-instance-1",
			SubjectType: "assignment", SubjectID: "assignment-1",
			Payload: json.RawMessage(`{"assignment":{},"task":{}}`),
		}); err != nil {
			return err
		}
		return tx.Outbox().Append(ctx, ports.OutboxMessage{
			ID: "message-2", Type: "workflow.started",
			SubjectType: "workflow", SubjectID: "workflow-1",
			Payload: json.RawMessage(`{"workflow_id":"workflow-1"}`),
		})
	}); err != nil {
		t.Fatalf("append outbox: %v", err)
	}

	transport := &stubTransport{}
	registry := metrics.NewRegistry()
	publisher, err := NewPublisher(store, transport, clock.System{}, 10)
	if err != nil {
		t.Fatalf("NewPublisher() error = %v", err)
	}
	publisher.WithMetrics(registry)
	published, err := publisher.PublishOnce(context.Background())
	if err != nil {
		t.Fatalf("PublishOnce() error = %v", err)
	}
	if published != 2 {
		t.Fatalf("published = %d, want 2", published)
	}
	if registry.OutboxPublishAttempts.Value() != 2 || registry.OutboxPublishSucceeded.Value() != 2 ||
		registry.OutboxPublishRetries.Value() != 0 || registry.OutboxPublishDeadLettered.Value() != 0 {
		t.Fatalf("metrics = attempts %d, succeeded %d, retries %d, dead-lettered %d",
			registry.OutboxPublishAttempts.Value(), registry.OutboxPublishSucceeded.Value(),
			registry.OutboxPublishRetries.Value(), registry.OutboxPublishDeadLettered.Value())
	}
	if len(transport.published) != 2 {
		t.Fatalf("transport published = %d, want 2", len(transport.published))
	}
	if transport.published[0].topic != protocol.TopicExecutionAssignPrefix+"worker-instance-1" {
		t.Errorf("first topic = %q", transport.published[0].topic)
	}
	if transport.published[1].topic != protocol.TopicWorkflowEventsOut {
		t.Errorf("second topic = %q", transport.published[1].topic)
	}
	if transport.published[1].envelope.MessageID != "message-2" {
		t.Errorf("message id = %q", transport.published[1].envelope.MessageID)
	}

	published, err = publisher.PublishOnce(context.Background())
	if err != nil {
		t.Fatalf("second PublishOnce() error = %v", err)
	}
	if published != 0 {
		t.Fatalf("second published = %d, want 0", published)
	}
}

func TestPublishRetriesAfterTransportFailure(t *testing.T) {
	store := memory.NewStore()
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Outbox().Append(ctx, ports.OutboxMessage{
			ID: "message-1", Type: protocol.TypeExecutionAssign,
			Topic:       protocol.TopicExecutionAssignPrefix + "worker-instance-1",
			SubjectType: "assignment", SubjectID: "assignment-1",
			Payload: json.RawMessage(`{"assignment":{},"task":{}}`),
		})
	}); err != nil {
		t.Fatalf("append outbox: %v", err)
	}

	transport := &stubTransport{failOnce: true}
	fakeClock := &stubClock{now: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	registry := metrics.NewRegistry()
	publisher, err := NewPublisher(store, transport, fakeClock, 10)
	if err != nil {
		t.Fatalf("NewPublisher() error = %v", err)
	}
	publisher.WithMetrics(registry)
	if _, err := publisher.PublishOnce(context.Background()); err == nil {
		t.Fatal("expected first publish to fail")
	}
	fakeClock.Advance(2 * time.Second)
	published, err := publisher.PublishOnce(context.Background())
	if err != nil {
		t.Fatalf("retry PublishOnce() error = %v", err)
	}
	if published != 1 || len(transport.published) != 1 {
		t.Fatalf("published = %d, transport = %d", published, len(transport.published))
	}
	if registry.OutboxPublishAttempts.Value() != 2 || registry.OutboxPublishSucceeded.Value() != 1 ||
		registry.OutboxPublishRetries.Value() != 1 || registry.OutboxPublishDeadLettered.Value() != 0 {
		t.Fatalf("metrics = attempts %d, succeeded %d, retries %d, dead-lettered %d",
			registry.OutboxPublishAttempts.Value(), registry.OutboxPublishSucceeded.Value(),
			registry.OutboxPublishRetries.Value(), registry.OutboxPublishDeadLettered.Value())
	}
}

func TestPublishDeadLettersAfterMaxAttempts(t *testing.T) {
	store := memory.NewStore()
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Outbox().Append(ctx, ports.OutboxMessage{
			ID: "message-1", Type: protocol.TypeExecutionAssign,
			Topic:       protocol.TopicExecutionAssignPrefix + "worker-instance-1",
			SubjectType: "assignment", SubjectID: "assignment-1",
			Payload: json.RawMessage(`{"assignment":{},"task":{}}`),
		})
	}); err != nil {
		t.Fatalf("append outbox: %v", err)
	}

	fakeClock := &stubClock{now: time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)}
	registry := metrics.NewRegistry()
	publisher, err := NewPublisher(store, &stubTransport{failAlways: true}, fakeClock, 10)
	if err != nil {
		t.Fatalf("NewPublisher() error = %v", err)
	}
	publisher.WithRetry(2, time.Second).WithMetrics(registry)

	if _, err := publisher.PublishOnce(context.Background()); err == nil {
		t.Fatal("expected first publish to fail")
	}
	fakeClock.Advance(2 * time.Second)
	if _, err := publisher.PublishOnce(context.Background()); err == nil {
		t.Fatal("expected second publish to fail and dead-letter")
	}

	messages := store.OutboxMessages()
	if len(messages) != 1 {
		t.Fatalf("outbox messages = %d, want 1", len(messages))
	}
	if messages[0].Attempts != 2 || messages[0].DeadLetteredAt == nil {
		t.Fatalf("outbox message = %+v, want attempts=2 and dead-lettered", messages[0])
	}
	published, err := publisher.PublishOnce(context.Background())
	if err != nil || published != 0 {
		t.Fatalf("dead-lettered publish = %d, %v; want 0, nil", published, err)
	}
	if registry.OutboxPublishAttempts.Value() != 2 || registry.OutboxPublishSucceeded.Value() != 0 ||
		registry.OutboxPublishRetries.Value() != 1 || registry.OutboxPublishDeadLettered.Value() != 1 {
		t.Fatalf("metrics = attempts %d, succeeded %d, retries %d, dead-lettered %d",
			registry.OutboxPublishAttempts.Value(), registry.OutboxPublishSucceeded.Value(),
			registry.OutboxPublishRetries.Value(), registry.OutboxPublishDeadLettered.Value())
	}
}
