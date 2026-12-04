// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package definition

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/domain/dag"
)

const validDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: document-pipeline
  version: 1
spec:
  nodes:
    - id: extract
      taskType: llm_extract
      agent: extractor
    - id: summarize
      taskType: llm_summarize
      join: all
  edges:
    - from: START
      to: extract
    - from: extract
      to: summarize
    - from: summarize
      to: END
`

func TestParseValidDocument(t *testing.T) {
	definition, err := Parse([]byte(validDocument))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	if definition.Name != "document-pipeline" || definition.Version != 1 {
		t.Fatalf("definition = %+v, want name document-pipeline version 1", definition)
	}
	if got := definition.Graph.TopologicalOrder(); len(got) != 2 || got[0] != "extract" || got[1] != "summarize" {
		t.Fatalf("topological order = %v, want [extract summarize]", got)
	}
	node, ok := definition.Graph.Node("summarize")
	if !ok || node.Join != dag.JoinAll {
		t.Fatalf("node summarize = (%+v, %v), want join all", node, ok)
	}
}

const sandboxedDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: code-pipeline
  version: 1
spec:
  nodes:
    - id: execute
      taskType: model_code_execution
      executionTrust: UNTRUSTED
      sandboxPolicy:
        isolationLevel: CONTAINER
        network:
          mode: DENY_ALL
        fileSystem:
          mode: READ_ONLY_INPUTS
        secrets:
          mode: NONE
        resourceLimits:
          cpuMillicores: 1000
          memoryBytes: 1073741824
        outputQuota:
          maxBytes: 134217728
          maxArtifacts: 16
  edges:
    - from: START
      to: execute
    - from: execute
      to: END
`

func TestParseSandboxPolicy(t *testing.T) {
	parsed, err := Parse([]byte(sandboxedDocument))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	node, ok := parsed.Graph.Node("execute")
	if !ok {
		t.Fatal("node execute not found")
	}
	if node.ExecutionTrust != "UNTRUSTED" {
		t.Fatalf("execution trust = %q, want UNTRUSTED", node.ExecutionTrust)
	}
	if node.SandboxPolicy == nil || node.SandboxPolicy.IsolationLevel != "CONTAINER" {
		t.Fatalf("sandbox policy = %+v, want CONTAINER", node.SandboxPolicy)
	}
	if node.SandboxPolicy.ResourceLimits == nil || node.SandboxPolicy.ResourceLimits.CPUMillicores == nil ||
		*node.SandboxPolicy.ResourceLimits.CPUMillicores != 1000 {
		t.Fatalf("resource limits = %+v, want cpu 1000", node.SandboxPolicy.ResourceLimits)
	}
}

func TestParseNodePriority(t *testing.T) {
	withPriority := strings.Replace(sandboxedDocument,
		"      executionTrust: UNTRUSTED", "      executionTrust: UNTRUSTED\n      priority: 10", 1)
	parsed, err := Parse([]byte(withPriority))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	node, ok := parsed.Graph.Node("execute")
	if !ok || node.Priority != 10 {
		t.Fatalf("priority = %d, want 10", node.Priority)
	}

	parsed, err = Parse([]byte(sandboxedDocument))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	node, _ = parsed.Graph.Node("execute")
	if node.Priority != dag.DefaultPriority {
		t.Fatalf("default priority = %d, want %d", node.Priority, dag.DefaultPriority)
	}

	outOfRange := strings.Replace(sandboxedDocument,
		"      executionTrust: UNTRUSTED", "      executionTrust: UNTRUSTED\n      priority: 101", 1)
	_, err = Parse([]byte(outOfRange))
	var parseErr *Error
	if !errors.As(err, &parseErr) || parseErr.Code != "priority_invalid" {
		t.Fatalf("Parse() error = %v, want priority_invalid", err)
	}
}

func TestParseTimeoutAndRetry(t *testing.T) {
	raw := strings.Replace(validDocument,
		"      agent: extractor",
		"      agent: extractor\n      timeout: 30s\n      retry:\n        maxAttempts: 3\n        backoff: 5s", 1)
	parsed, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}
	node, ok := parsed.Graph.Node("extract")
	if !ok {
		t.Fatal("node extract not found")
	}
	if node.Timeout != 30*time.Second || node.MaxAttempts != 3 || node.RetryBackoff != 5*time.Second {
		t.Fatalf("node = %+v, want timeout 30s attempts 3 backoff 5s", node)
	}
}

func TestParseRejectsInvalidTimeoutAndRetry(t *testing.T) {
	tests := []struct {
		name   string
		mutate string
	}{
		{"zero timeout", "      timeout: 0s"},
		{"invalid timeout", "      timeout: soon"},
		{"zero attempts", "      retry:\n        maxAttempts: 0"},
		{"too many attempts", "      retry:\n        maxAttempts: 11"},
		{"negative backoff", "      retry:\n        maxAttempts: 2\n        backoff: -1s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := strings.Replace(validDocument, "      agent: extractor", "      agent: extractor\n"+tt.mutate, 1)
			_, err := Parse([]byte(raw))
			if err == nil {
				t.Fatal("Parse() error = nil, want error")
			}
		})
	}
}

func TestParseRejectsUntrustedWithoutSandbox(t *testing.T) {
	raw := strings.Replace(sandboxedDocument,
		`      sandboxPolicy:
        isolationLevel: CONTAINER
        network:
          mode: DENY_ALL
        fileSystem:
          mode: READ_ONLY_INPUTS
        secrets:
          mode: NONE
        resourceLimits:
          cpuMillicores: 1000
          memoryBytes: 1073741824
        outputQuota:
          maxBytes: 134217728
          maxArtifacts: 16
`, "", 1)
	_, err := Parse([]byte(raw))
	var parseErr *Error
	if !errors.As(err, &parseErr) || parseErr.Code != "sandbox_policy_invalid" {
		t.Fatalf("Parse() error = %v, want sandbox_policy_invalid", err)
	}
}

func TestParseRejectsInvalidSandboxPolicy(t *testing.T) {
	raw := strings.Replace(sandboxedDocument, "isolationLevel: CONTAINER", "isolationLevel: VM", 1)
	_, err := Parse([]byte(raw))
	var parseErr *Error
	if !errors.As(err, &parseErr) || parseErr.Code != "sandbox_policy_invalid" {
		t.Fatalf("Parse() error = %v, want sandbox_policy_invalid", err)
	}
}

func TestParseRejectsInvalidDocuments(t *testing.T) {
	override := func(old, replacement string) string {
		return strings.Replace(validDocument, old, replacement, 1)
	}

	tests := []struct {
		name string
		raw  string
		code string
	}{
		{"empty", "   \n", "yaml_empty"},
		{"malformed", "apiVersion: [", "yaml_invalid"},
		{"unknown field", override("  version: 1", "  version: 1\n  owner: team-a"), "yaml_invalid"},
		{"wrong api version", override(APIVersion, "neoflow.io/v2"), "api_version_unsupported"},
		{"wrong kind", override("kind: Workflow", "kind: Pipeline"), "kind_unsupported"},
		{"empty name", override("name: document-pipeline", "name: \"  \""), "name_empty"},
		{"zero version", override("version: 1", "version: 0"), "version_invalid"},

		{"condition unsupported", override("    - from: extract", "    - from: extract\n      condition: \"outputs.extract.confidence > 0.8\""), "field_unsupported"},
		{"cycle", override("    - from: summarize", "    - from: summarize\n      to: extract\n    - from: extract"), "cycle_detected"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.raw))
			if err == nil {
				t.Fatal("Parse() error = nil, want error")
			}
			var parseErr *Error
			if errors.As(err, &parseErr) && parseErr.Code == tt.code {
				return
			}
			var validationErr *dag.ValidationError
			if errors.As(err, &validationErr) {
				for _, issue := range validationErr.Issues {
					if issue.Code == tt.code {
						return
					}
				}
			}
			t.Fatalf("error = %v, want code %q", err, tt.code)
		})
	}
}
