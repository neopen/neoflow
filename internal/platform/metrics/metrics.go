// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package metrics 提供无外部依赖的进程内计数器与 Prometheus 文本输出。
package metrics

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Counter 是并发安全的单调计数器。
type Counter struct {
	value atomic.Uint64
}

// Inc 将计数器加一。
func (c *Counter) Inc() { c.value.Add(1) }

// Add 将计数器增加 delta。
func (c *Counter) Add(delta uint64) { c.value.Add(delta) }

// Value 返回当前计数。
func (c *Counter) Value() uint64 { return c.value.Load() }

// Registry 汇总控制面运行指标，由进程内组件共享。
type Registry struct {
	OutboxPublishAttempts     Counter
	OutboxPublishSucceeded    Counter
	OutboxPublishRetries      Counter
	OutboxPublishDeadLettered Counter
}

// NewRegistry 构造一组从零开始的指标。
func NewRegistry() *Registry { return &Registry{} }

// WritePrometheus 按稳定顺序输出 Prometheus 文本格式计数器。
func (r *Registry) WritePrometheus(w io.Writer) error {
	if r == nil {
		return nil
	}
	items := []struct {
		name  string
		help  string
		value uint64
	}{
		{
			name:  "neoflow_outbox_publish_attempts_total",
			help:  "Total Outbox messages handed to the transport.",
			value: r.OutboxPublishAttempts.Value(),
		},
		{
			name:  "neoflow_outbox_publish_succeeded_total",
			help:  "Total Outbox messages marked published.",
			value: r.OutboxPublishSucceeded.Value(),
		},
		{
			name:  "neoflow_outbox_publish_retries_total",
			help:  "Total Outbox delivery retries scheduled.",
			value: r.OutboxPublishRetries.Value(),
		},
		{
			name:  "neoflow_outbox_publish_dead_lettered_total",
			help:  "Total Outbox messages moved to the dead-letter state.",
			value: r.OutboxPublishDeadLettered.Value(),
		},
	}
	for _, item := range items {
		if _, err := fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n",
			item.name, item.help, item.name, item.name, item.value); err != nil {
			return err
		}
	}
	return nil
}
