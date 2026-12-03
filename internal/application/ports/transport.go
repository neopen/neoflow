// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package ports

import (
	"context"
	"encoding/json"
	"errors"
)

// ErrInvalidMessage 表示消息结构永久无效，重投不会成功。
var ErrInvalidMessage = errors.New("ports: invalid message")

// Envelope 是传输中立的跨服务消息信封。
// 业务字段统一放在 Payload，路由与传输元数据只放在 Headers。
type Envelope struct {
	MessageID string
	Type      string
	Subject   string
	Payload   json.RawMessage
	Headers   map[string]string
}

// Handler 处理一条已解码的消息；返回错误时由适配器决定重投或死信。
type Handler func(ctx context.Context, envelope Envelope) error

// Subscription 描述一个逻辑订阅，Topic 与消费组由适配器映射为物理资源。
type Subscription struct {
	Topic         string
	ConsumerGroup string
	ConsumerName  string
}

// Capabilities 描述适配器语义，调度与可靠性策略据此降级。
type Capabilities struct {
	Ordering        string
	Delivery        string
	MaxPayloadBytes int
	SupportsBatch   bool
}

// Transport 是跨服务消息传输端口，可由 Redis、MQ 或 RPC 适配器实现。
type Transport interface {
	Publish(ctx context.Context, topic string, envelope Envelope) error
	Subscribe(ctx context.Context, subscription Subscription, handler Handler) error
	Capabilities() Capabilities
	Close(ctx context.Context) error
}
