// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package messaging

import (
	"context"
	"errors"
	"testing"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
)

func TestWithInboxSkipsProcessedMessages(t *testing.T) {
	store := memory.NewStore()
	calls := 0
	handler := WithInbox(store, func(context.Context, ports.Envelope) error {
		calls++
		return nil
	})
	envelope := ports.Envelope{MessageID: "message-001", Type: "test"}

	if err := handler(context.Background(), envelope); err != nil {
		t.Fatalf("first handle error = %v", err)
	}
	if err := handler(context.Background(), envelope); err != nil {
		t.Fatalf("second handle error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("handler calls = %d, want 1", calls)
	}
}

func TestWithInboxRetriesFailedMessages(t *testing.T) {
	store := memory.NewStore()
	calls := 0
	handler := WithInbox(store, func(context.Context, ports.Envelope) error {
		calls++
		if calls == 1 {
			return errors.New("temporary failure")
		}
		return nil
	})
	envelope := ports.Envelope{MessageID: "message-001", Type: "test"}

	if err := handler(context.Background(), envelope); err == nil {
		t.Fatal("expected first handle to fail")
	}
	if err := handler(context.Background(), envelope); err != nil {
		t.Fatalf("retry handle error = %v", err)
	}
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
}

func TestWithInboxRejectsEmptyMessageID(t *testing.T) {
	handler := WithInbox(memory.NewStore(), func(context.Context, ports.Envelope) error { return nil })
	if err := handler(context.Background(), ports.Envelope{}); !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("error = %v, want ErrInvalidMessage", err)
	}
}
