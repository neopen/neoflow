// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package redisstream 使用 Redis Streams 实现传输端口，提供至少一次投递与死信。
package redisstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/neopen/neoflow/internal/application/ports"
)

const (
	fieldMessageID   = "message_id"
	fieldMessageType = "message_type"
	fieldSubject     = "subject"
	fieldPayload     = "payload"
	fieldHeaders     = "headers"

	fieldSourceStream = "source_stream"
	fieldSourceID     = "source_message_id"
	fieldFailure      = "failure_reason"
	fieldFailedAt     = "failed_at"

	busyGroupPrefix = "BUSYGROUP"
	maxPayloadBytes = 1 << 20
)

// ClientOptions 控制 Redis 连接池与超时。
type ClientOptions struct {
	PoolSize     int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

// Options 控制 Stream 命名、消费组与重投策略。
type Options struct {
	Prefix        string
	Environment   string
	ConsumerGroup string
	ConsumerName  string
	MaxLen        int64
	ClaimMinIdle  time.Duration
	ReadBlock     time.Duration
	Reconnect     time.Duration
	Batch         int64
	MaxDeliveries int64
	Logger        *slog.Logger
}

// Transport 是 Redis Streams 的传输适配器。
type Transport struct {
	client *goredis.Client
	opts   Options
}

// NewClient 从 redis:// 或 rediss:// URL 创建客户端；不在构造时阻塞探活。
func NewClient(url string, opts ClientOptions) (*goredis.Client, error) {
	options, err := goredis.ParseURL(strings.TrimSpace(url))
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	if opts.PoolSize > 0 {
		options.PoolSize = opts.PoolSize
	}
	if opts.DialTimeout > 0 {
		options.DialTimeout = opts.DialTimeout
	}
	if opts.ReadTimeout > 0 {
		options.ReadTimeout = opts.ReadTimeout
	}
	if opts.WriteTimeout > 0 {
		options.WriteTimeout = opts.WriteTimeout
	}
	return goredis.NewClient(options), nil
}

// New 包装已创建的客户端；客户端生命周期由 Transport 管理。
func New(client *goredis.Client, opts Options) (*Transport, error) {
	if client == nil {
		return nil, errors.New("redis transport: client must not be nil")
	}
	if strings.TrimSpace(opts.Prefix) == "" {
		return nil, errors.New("redis transport: prefix must not be empty")
	}
	if strings.TrimSpace(opts.Environment) == "" {
		return nil, errors.New("redis transport: environment must not be empty")
	}
	if strings.TrimSpace(opts.ConsumerGroup) == "" {
		return nil, errors.New("redis transport: consumer group must not be empty")
	}
	if strings.TrimSpace(opts.ConsumerName) == "" {
		opts.ConsumerName = defaultConsumerName()
	}
	if opts.MaxLen <= 0 || opts.Batch <= 0 || opts.MaxDeliveries <= 0 {
		return nil, errors.New("redis transport: max_len, batch and max_deliveries must be positive")
	}
	if opts.ClaimMinIdle <= 0 || opts.ReadBlock <= 0 || opts.Reconnect <= 0 {
		return nil, errors.New("redis transport: claim_min_idle, read_block and reconnect must be positive")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Transport{client: client, opts: opts}, nil
}

// Capabilities 报告 Redis Streams 的投递语义。
func (t *Transport) Capabilities() ports.Capabilities {
	return ports.Capabilities{
		Ordering:        "none",
		Delivery:        "at-least-once",
		MaxPayloadBytes: maxPayloadBytes,
		SupportsBatch:   true,
	}
}

// Publish 将信封追加到逻辑主题对应的 Stream。
func (t *Transport) Publish(ctx context.Context, topic string, envelope ports.Envelope) error {
	if strings.TrimSpace(topic) == "" {
		return errors.New("redis transport: topic must not be empty")
	}
	if envelope.MessageID == "" || envelope.Type == "" {
		return errors.New("redis transport: message_id and type must not be empty")
	}
	if len(envelope.Payload) == 0 || !json.Valid(envelope.Payload) {
		return errors.New("redis transport: payload must be valid JSON")
	}
	headers := envelope.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	encodedHeaders, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("encode headers: %w", err)
	}

	err = t.client.XAdd(ctx, &goredis.XAddArgs{
		Stream: t.key(topic),
		MaxLen: t.opts.MaxLen,
		Approx: true,
		Values: []any{
			fieldMessageID, envelope.MessageID,
			fieldMessageType, envelope.Type,
			fieldSubject, envelope.Subject,
			fieldPayload, string(envelope.Payload),
			fieldHeaders, string(encodedHeaders),
		},
	}).Err()
	if err != nil {
		return fmt.Errorf("publish %s to %s: %w", envelope.MessageID, topic, err)
	}
	return nil
}

// Subscribe 阻塞消费一个逻辑主题；连接或读取失败时按退避重建，直到上下文取消。
func (t *Transport) Subscribe(ctx context.Context, subscription ports.Subscription, handler ports.Handler) error {
	if handler == nil {
		return errors.New("redis transport: handler must not be nil")
	}
	topic := strings.TrimSpace(subscription.Topic)
	if topic == "" {
		return errors.New("redis transport: subscription topic must not be empty")
	}
	group := strings.TrimSpace(subscription.ConsumerGroup)
	if group == "" {
		group = t.opts.ConsumerGroup
	}
	consumer := strings.TrimSpace(subscription.ConsumerName)
	if consumer == "" {
		consumer = t.opts.ConsumerName
	}
	stream := t.key(topic)

	for {
		if err := t.ensureGroup(ctx, stream, group); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			t.opts.Logger.Warn("redis consumer group setup failed", "stream", stream, "error", err)
			if !sleep(ctx, t.opts.Reconnect) {
				return nil
			}
			continue
		}
		if err := t.consume(ctx, stream, group, consumer, handler); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			t.opts.Logger.Warn("redis subscription interrupted", "stream", stream, "error", err)
			if !sleep(ctx, t.opts.Reconnect) {
				return nil
			}
			continue
		}
		return nil
	}
}

// Close 关闭底层 Redis 客户端。
func (t *Transport) Close(_ context.Context) error {
	return t.client.Close()
}

func (t *Transport) consume(ctx context.Context, stream, group, consumer string, handler ports.Handler) error {
	for {
		t.reclaim(ctx, stream, group, consumer, handler)

		result, err := t.client.XReadGroup(ctx, &goredis.XReadGroupArgs{
			Group:    group,
			Consumer: consumer,
			Streams:  []string{stream, ">"},
			Count:    t.opts.Batch,
			Block:    t.opts.ReadBlock,
		}).Result()
		if errors.Is(err, goredis.Nil) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read group %s: %w", group, err)
		}
		for _, batch := range result {
			for _, message := range batch.Messages {
				t.deliver(ctx, stream, group, message, handler)
			}
		}
	}
}

func (t *Transport) reclaim(ctx context.Context, stream, group, consumer string, handler ports.Handler) {
	pending, err := t.client.XPendingExt(ctx, &goredis.XPendingExtArgs{
		Stream: stream,
		Group:  group,
		Start:  "-",
		End:    "+",
		Count:  t.opts.Batch,
		Idle:   t.opts.ClaimMinIdle,
	}).Result()
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, goredis.Nil) {
			t.opts.Logger.Warn("inspect pending messages failed", "stream", stream, "group", group, "error", err)
		}
		return
	}

	for _, entry := range pending {
		if entry.RetryCount <= t.opts.MaxDeliveries {
			continue
		}
		t.moveToDeadLetter(ctx, stream, group, entry.ID, "max deliveries exceeded")
	}

	claimed, _, err := t.client.XAutoClaim(ctx, &goredis.XAutoClaimArgs{
		Stream:   stream,
		Group:    group,
		Consumer: consumer,
		MinIdle:  t.opts.ClaimMinIdle,
		Start:    "0-0",
		Count:    t.opts.Batch,
	}).Result()
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, goredis.Nil) {
			t.opts.Logger.Warn("reclaim pending messages failed", "stream", stream, "group", group, "error", err)
		}
		return
	}
	for _, message := range claimed {
		t.deliver(ctx, stream, group, message, handler)
	}
}

func (t *Transport) deliver(ctx context.Context, stream, group string, message goredis.XMessage, handler ports.Handler) {
	envelope, err := decode(message)
	if err != nil {
		t.moveToDeadLetter(ctx, stream, group, message.ID, err.Error())
		return
	}
	if err := handler(ctx, envelope); err != nil {
		if errors.Is(err, ports.ErrInvalidMessage) {
			t.moveToDeadLetter(ctx, stream, group, message.ID, err.Error())
			return
		}
		t.opts.Logger.Warn("message handler failed; left pending",
			"stream", stream, "message_id", envelope.MessageID, "error", err)
		return
	}
	if err := t.client.XAck(ctx, stream, group, message.ID).Err(); err != nil {
		t.opts.Logger.Warn("ack message failed", "stream", stream, "message_id", envelope.MessageID, "error", err)
	}
}

func (t *Transport) moveToDeadLetter(ctx context.Context, stream, group, id, reason string) {
	values, err := t.client.XRangeN(ctx, stream, id, id, 1).Result()
	if err != nil {
		t.opts.Logger.Warn("load dead letter payload failed", "stream", stream, "redis_id", id, "error", err)
		return
	}
	if len(values) == 0 {
		_ = t.client.XAck(ctx, stream, group, id)
		return
	}

	fields := make([]any, 0, len(values[0].Values)*2+8)
	for key, value := range values[0].Values {
		fields = append(fields, key, value)
	}
	fields = append(fields,
		fieldSourceStream, stream,
		fieldSourceID, id,
		fieldFailure, reason,
		fieldFailedAt, time.Now().UTC().Format(time.RFC3339Nano),
	)
	if err := t.client.XAdd(ctx, &goredis.XAddArgs{
		Stream: t.key("dlq"),
		MaxLen: t.opts.MaxLen,
		Approx: true,
		Values: fields,
	}).Err(); err != nil {
		t.opts.Logger.Warn("write dead letter failed", "stream", stream, "redis_id", id, "error", err)
		return
	}
	if err := t.client.XAck(ctx, stream, group, id).Err(); err != nil {
		t.opts.Logger.Warn("ack dead letter failed", "stream", stream, "redis_id", id, "error", err)
		return
	}
	t.opts.Logger.Warn("message moved to dead letter", "stream", stream, "redis_id", id, "reason", reason)
}

func (t *Transport) ensureGroup(ctx context.Context, stream, group string) error {
	err := t.client.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil && !strings.HasPrefix(err.Error(), busyGroupPrefix) {
		return err
	}
	return nil
}

func (t *Transport) key(topic string) string {
	return fmt.Sprintf("%s:%s:%s", t.opts.Prefix, t.opts.Environment, topic)
}

func decode(message goredis.XMessage) (ports.Envelope, error) {
	envelope := ports.Envelope{
		MessageID: value(message.Values, fieldMessageID),
		Type:      value(message.Values, fieldMessageType),
		Subject:   value(message.Values, fieldSubject),
	}
	payload := value(message.Values, fieldPayload)
	if envelope.MessageID == "" {
		return ports.Envelope{}, fmt.Errorf("%w: missing %s", ports.ErrInvalidMessage, fieldMessageID)
	}
	if envelope.Type == "" {
		return ports.Envelope{}, fmt.Errorf("%w: missing %s", ports.ErrInvalidMessage, fieldMessageType)
	}
	if payload == "" || !json.Valid([]byte(payload)) {
		return ports.Envelope{}, fmt.Errorf("%w: invalid %s", ports.ErrInvalidMessage, fieldPayload)
	}
	envelope.Payload = json.RawMessage(payload)

	headers := value(message.Values, fieldHeaders)
	if headers != "" {
		if err := json.Unmarshal([]byte(headers), &envelope.Headers); err != nil {
			return ports.Envelope{}, fmt.Errorf("%w: invalid %s: %w", ports.ErrInvalidMessage, fieldHeaders, err)
		}
	}
	return envelope, nil
}

func value(values map[string]any, key string) string {
	raw, ok := values[key]
	if !ok {
		return ""
	}
	switch typed := raw.(type) {
	case string:
		return typed
	case []byte:
		return string(typed)
	default:
		return fmt.Sprint(typed)
	}
}

func defaultConsumerName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "neoflow"
	}
	return host + "-" + strconv.Itoa(os.Getpid())
}

func sleep(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Checker 将 Redis 连通性纳入就绪检查。
type Checker struct {
	client *goredis.Client
}

// NewChecker 包装 Redis 客户端为健康检查项。
func NewChecker(client *goredis.Client) *Checker {
	return &Checker{client: client}
}

// Name 返回检查项名称。
func (c *Checker) Name() string { return "redis" }

// Check 执行 PING。
func (c *Checker) Check(ctx context.Context) error {
	if err := c.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis ping: %w", err)
	}
	return nil
}
