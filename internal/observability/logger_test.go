// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package observability

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestNewLoggerWritesJSON(t *testing.T) {
	var buf bytes.Buffer
	logger, err := NewLogger(&buf, "debug", "test")
	if err != nil {
		t.Fatalf("NewLogger() error = %v", err)
	}
	logger.Info("started", "port", 8080)

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("log output is not JSON: %v (%s)", err, buf.String())
	}
	if entry["msg"] != "started" {
		t.Errorf("msg = %v", entry["msg"])
	}
	if entry["service"] != "neoflow" || entry["env"] != "test" {
		t.Errorf("missing base attributes: %v", entry)
	}
	if entry["port"] != float64(8080) {
		t.Errorf("port = %v", entry["port"])
	}
}

func TestNewLoggerLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	logger, err := NewLogger(&buf, "warn", "test")
	if err != nil {
		t.Fatalf("NewLogger() error = %v", err)
	}
	logger.Info("ignored")
	if strings.TrimSpace(buf.String()) != "" {
		t.Errorf("info log should be filtered at warn level: %s", buf.String())
	}
	logger.Warn("kept")
	if !strings.Contains(buf.String(), "kept") {
		t.Errorf("warn log should be emitted: %s", buf.String())
	}
}

func TestNewLoggerRejectsUnknownLevel(t *testing.T) {
	if _, err := NewLogger(&bytes.Buffer{}, "verbose", "test"); err == nil {
		t.Fatal("expected error for unknown level")
	}
}
