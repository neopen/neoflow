// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package messaging 提供与传输适配器无关的消息处理装饰器。
package messaging

import (
	"context"
	"fmt"

	"github.com/neopen/neoflow/internal/application/ports"
)

// WithInbox 按 message_id 做成功后去重：处理成功才写入 inbox，失败消息仍可重投。
func WithInbox(tx ports.Transactor, next ports.Handler) ports.Handler {
	return func(ctx context.Context, envelope ports.Envelope) error {
		if envelope.MessageID == "" {
			return fmt.Errorf("%w: message_id must not be empty", ports.ErrInvalidMessage)
		}

		var seen bool
		if err := tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
			var err error
			seen, err = store.Inbox().Seen(ctx, envelope.MessageID)
			return err
		}); err != nil {
			return fmt.Errorf("check inbox: %w", err)
		}
		if seen {
			return nil
		}

		if err := next(ctx, envelope); err != nil {
			return err
		}

		if err := tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
			return store.Inbox().MarkProcessed(ctx, envelope.MessageID)
		}); err != nil {
			return fmt.Errorf("mark inbox: %w", err)
		}
		return nil
	}
}
