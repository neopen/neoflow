// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package recovery

import (
	"encoding/json"
	"testing"
	"time"
)

func validCheckpointParams() NewCheckpointParams {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	return NewCheckpointParams{
		ID:              "checkpoint-1",
		ExecutionID:     "exec-1",
		AssignmentID:    "assignment-1",
		NodeExecutionID: "node-exec-1",
		RunID:           "run-1",
		TenantID:        "tenant-1",
		WorkflowID:      "workflow-1",
		FencingToken:    7,
		Sequence:        3,
		StateVersion:    12,
		Resource:        json.RawMessage(`{"resource_id":"resource-1","resource_type":"OTHER"}`),
		CreatedAt:       now,
		ReceivedAt:      now.Add(time.Second),
	}
}

func TestNewCheckpointValidatesRequiredFields(t *testing.T) {
	params := validCheckpointParams()
	item, err := NewCheckpoint(params)
	if err != nil {
		t.Fatalf("NewCheckpoint() error = %v", err)
	}
	if item.ID != params.ID || item.Sequence != params.Sequence || item.StateVersion != params.StateVersion {
		t.Fatalf("checkpoint = %+v", item)
	}
	if !item.CreatedAt.Equal(params.CreatedAt) || !item.ReceivedAt.Equal(params.ReceivedAt) {
		t.Fatalf("timestamps = %v, %v", item.CreatedAt, item.ReceivedAt)
	}

	invalid := []func(*NewCheckpointParams){
		func(p *NewCheckpointParams) { p.ID = "" },
		func(p *NewCheckpointParams) { p.ExecutionID = " " },
		func(p *NewCheckpointParams) { p.AssignmentID = "" },
		func(p *NewCheckpointParams) { p.NodeExecutionID = "" },
		func(p *NewCheckpointParams) { p.RunID = "" },
		func(p *NewCheckpointParams) { p.TenantID = "" },
		func(p *NewCheckpointParams) { p.WorkflowID = "" },
		func(p *NewCheckpointParams) { p.FencingToken = 0 },
		func(p *NewCheckpointParams) { p.Sequence = 0 },
		func(p *NewCheckpointParams) { p.StateVersion = -1 },
		func(p *NewCheckpointParams) { p.Resource = nil },
		func(p *NewCheckpointParams) { p.Resource = json.RawMessage(`not-json`) },
		func(p *NewCheckpointParams) { p.Resource = json.RawMessage(`[]`) },
		func(p *NewCheckpointParams) { p.CreatedAt = time.Time{} },
		func(p *NewCheckpointParams) { p.ReceivedAt = time.Time{} },
	}
	for index, mutate := range invalid {
		params := validCheckpointParams()
		mutate(&params)
		if _, err := NewCheckpoint(params); err == nil {
			t.Fatalf("case %d: expected validation error", index)
		}
	}
}

func TestCheckpointLifecycleTransitions(t *testing.T) {
	item, err := NewCheckpoint(validCheckpointParams())
	if err != nil {
		t.Fatalf("NewCheckpoint() error = %v", err)
	}
	if item.Status != CheckpointActive {
		t.Fatalf("status = %s, want ACTIVE", item.Status)
	}
	now := time.Date(2026, 12, 6, 10, 2, 0, 0, time.UTC)
	if err := item.Supersede("checkpoint-2", now); err != nil {
		t.Fatalf("Supersede() error = %v", err)
	}
	if item.Status != CheckpointSuperseded || item.SupersededBy != "checkpoint-2" || !item.UpdatedAt.Equal(now) {
		t.Fatalf("superseded checkpoint = %+v", item)
	}
	if err := item.Supersede("checkpoint-3", now); err == nil {
		t.Fatal("superseding a non-active checkpoint should fail")
	}
	if err := item.Expire(now); err == nil {
		t.Fatal("expiring a superseded checkpoint should fail")
	}

	active, err := NewCheckpoint(validCheckpointParams())
	if err != nil {
		t.Fatalf("NewCheckpoint() error = %v", err)
	}
	if err := active.Expire(now); err != nil {
		t.Fatalf("Expire() error = %v", err)
	}
	if active.Status != CheckpointExpired || !active.UpdatedAt.Equal(now) {
		t.Fatalf("expired checkpoint = %+v", active)
	}
	if err := active.Supersede("checkpoint-4", now); err == nil {
		t.Fatal("superseding an expired checkpoint should fail")
	}
	if err := active.Expire(now); err == nil {
		t.Fatal("expiring an expired checkpoint should fail")
	}
}

func TestCheckpointSameReport(t *testing.T) {
	params := validCheckpointParams()
	item, err := NewCheckpoint(params)
	if err != nil {
		t.Fatalf("NewCheckpoint() error = %v", err)
	}
	if !item.SameReport(params.ExecutionID, params.AssignmentID, params.FencingToken, params.Sequence, params.StateVersion, params.Resource) {
		t.Fatal("identical report should match")
	}
	if item.SameReport(params.ExecutionID, params.AssignmentID, params.FencingToken, params.Sequence, params.StateVersion+1, params.Resource) {
		t.Fatal("different state version must not match")
	}
	reordered := json.RawMessage(`{"resource_type":"OTHER","resource_id":"resource-1"}`)
	if !item.SameReport(params.ExecutionID, params.AssignmentID, params.FencingToken, params.Sequence, params.StateVersion, reordered) {
		t.Fatal("semantically identical resource should match")
	}
}
