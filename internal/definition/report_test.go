// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package definition

import "testing"

func TestValidateReportsDefinitionError(t *testing.T) {
	report := Validate([]byte(`apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  version: 1
spec:
  nodes: []
  edges: []
`))
	if report.Valid || len(report.Issues) != 1 || report.Issues[0].Code != "name_empty" {
		t.Fatalf("unexpected report: %+v", report)
	}
}

func TestValidateReportsGraphIssues(t *testing.T) {
	report := Validate([]byte(`apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: duplicate
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
    - id: a
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: END
`))
	if report.Valid {
		t.Fatal("report must be invalid")
	}
	var found bool
	for _, issue := range report.Issues {
		if issue.Code == "node_id_duplicate" {
			found = true
		}
	}
	if !found {
		t.Fatalf("issues = %+v, want node_id_duplicate", report.Issues)
	}
}
