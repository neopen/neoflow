// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package redisstream

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/neopen/neoflow/internal/application/ports"
)

func integrationTransport(t *testing.T) (*Transport, *goredis.Client, string) {
	t.Helper()
	url := os.Getenv("NEOFLOW_TEST_REDIS_URL")
	if url == "" {
		t.Skip("NEOFLOW_TEST_REDIS_URL not set")
	}
	client, err := NewClient(url, ClientOptions{PoolSize: 4, DialTimeout: 3 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("NewClient() error = %v", err)
	}
	prefix := "neoflow-test-" + uuid.NewString()
	transport, err := New(client, Options{
		Prefix:        prefix,
		Environment:   "test",
		ConsumerGroup: "test-group-" + uuid.NewString(),
		MaxLen:        1000,
		ClaimMinIdle:  100 * time.Millisecond,
		ReadBlock:     100 * time.Millisecond,
		Reconnect:     100 * time.Millisecond,
		Batch:         4,
		MaxDeliveries: 2,
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		_ = client.Close()
		t.Fatalf("New() error = %v", err)
	}
	t.Cleanup(func() {
		_ = transport.Close(context.Background())
	})
	return transport, client, prefix
}

func TestTransportPublishSubscribeIntegration(t *testing.T) {
	transport, client, _ := integrationTransport(t)
	topic := "in:test." + uuid.NewString()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	received := make(chan ports.Envelope, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = transport.Subscribe(ctx, ports.Subscription{Topic: topic}, func(_ context.Context, envelope ports.Envelope) error {
			received <- envelope
			return nil
		})
	}()

	payload := json.RawMessage(`{"hello":"world"}`)
	if err := transport.Publish(ctx, topic, ports.Envelope{
		MessageID: "message-001",
		Type:      "test.event",
		Subject:   "subject-001",
		Payload:   payload,
		Headers:   map[string]string{"trace_id": "trace-001"},
	}); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	select {
	case envelope := <-received:
		if envelope.MessageID != "message-001" || envelope.Type != "test.event" || envelope.Subject != "subject-001" {
			t.Fatalf("unexpected envelope: %+v", envelope)
		}
		if string(envelope.Payload) != string(payload) {
			t.Errorf("payload = %s", envelope.Payload)
		}
		if envelope.Headers["trace_id"] != "trace-001" {
			t.Errorf("headers = %v", envelope.Headers)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for message")
	}

	waitFor(t, func() bool {
		pending, err := client.XPending(ctx, transport.key(topic), transport.opts.ConsumerGroup).Result()
		return err == nil && pending.Count == 0
	})
	cancel()
	<-done
}

func TestTransportMovesPermanentFailuresToDeadLetter(t *testing.T) {
	transport, client, prefix := integrationTransport(t)
	topic := "in:test." + uuid.NewString()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	go func() {
		_ = transport.Subscribe(ctx, ports.Subscription{Topic: topic}, func(context.Context, ports.Envelope) error {
			return ports.ErrInvalidMessage
		})
	}()

	if err := transport.Publish(ctx, topic, ports.Envelope{
		MessageID: "message-invalid",
		Type:      "test.event",
		Payload:   json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	waitFor(t, func() bool {
		length, err := client.XLen(ctx, prefix+":test:dlq").Result()
		return err == nil && length > 0
	})
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}
