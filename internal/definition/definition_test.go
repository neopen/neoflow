// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package definition

import (
	"errors"
	"strings"
	"testing"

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
		{"retry unsupported", override("      agent: extractor", "      agent: extractor\n      retry:\n        maxAttempts: 3"), "field_unsupported"},
		{"timeout unsupported", override("      agent: extractor", "      agent: extractor\n      timeout: 5m"), "field_unsupported"},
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
