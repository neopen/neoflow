// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package metrics

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

func TestWritePrometheusRendersCounters(t *testing.T) {
	registry := NewRegistry()
	registry.OutboxPublishAttempts.Add(3)
	registry.OutboxPublishSucceeded.Inc()
	registry.OutboxPublishRetries.Add(2)
	registry.OutboxPublishDeadLettered.Inc()

	var buffer bytes.Buffer
	if err := registry.WritePrometheus(&buffer); err != nil {
		t.Fatalf("WritePrometheus() error = %v", err)
	}
	output := buffer.String()
	for _, want := range []string{
		"# TYPE neoflow_outbox_publish_attempts_total counter",
		"neoflow_outbox_publish_attempts_total 3",
		"neoflow_outbox_publish_succeeded_total 1",
		"neoflow_outbox_publish_retries_total 2",
		"neoflow_outbox_publish_dead_lettered_total 1",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("output missing %q:\n%s", want, output)
		}
	}
}

func TestCounterConcurrentIncrements(t *testing.T) {
	var counter Counter
	var group sync.WaitGroup
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			for range 1000 {
				counter.Inc()
			}
		}()
	}
	group.Wait()
	if counter.Value() != 8000 {
		t.Fatalf("value = %d, want 8000", counter.Value())
	}
}
