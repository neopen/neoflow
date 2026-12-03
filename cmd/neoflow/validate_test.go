// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/neopen/neoflow/internal/definition"
)

const validDefinition = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: pipeline
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
    - id: b
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: b
    - from: b
      to: END
`

func writeDefinition(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workflow.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write definition: %v", err)
	}
	return path
}

func TestValidateDefinitionValid(t *testing.T) {
	path := writeDefinition(t, validDefinition)
	var out bytes.Buffer

	if err := validateDefinition(&out, []string{path}); err != nil {
		t.Fatalf("validateDefinition() error = %v", err)
	}

	var report definition.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if !report.Valid || report.Name != "pipeline" || report.Version != 1 || report.Nodes != 2 || report.Edges != 3 {
		t.Fatalf("unexpected report: %+v", report)
	}
}

func TestValidateDefinitionInvalid(t *testing.T) {
	path := writeDefinition(t, `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: cycle
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
    - id: b
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: b
    - from: b
      to: a
`)
	var out bytes.Buffer

	err := validateDefinition(&out, []string{path})
	if err == nil {
		t.Fatal("expected error for invalid definition")
	}
	var report definition.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.Valid {
		t.Fatal("report must be invalid")
	}
	codes := make(map[string]bool, len(report.Issues))
	for _, issue := range report.Issues {
		codes[issue.Code] = true
	}
	if !codes["cycle_detected"] {
		t.Fatalf("issues = %+v, want cycle_detected", report.Issues)
	}
}

func TestValidateDefinitionRequiresPath(t *testing.T) {
	err := validateDefinition(&bytes.Buffer{}, nil)
	if err == nil || !strings.Contains(err.Error(), "usage") {
		t.Fatalf("error = %v, want usage error", err)
	}
}

func TestValidateDefinitionMissingFile(t *testing.T) {
	err := validateDefinition(&bytes.Buffer{}, []string{filepath.Join(t.TempDir(), "missing.yaml")})
	if err == nil || !strings.Contains(err.Error(), "read definition") {
		t.Fatalf("error = %v, want read error", err)
	}
}
