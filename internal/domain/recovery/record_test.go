// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package recovery

import (
	"testing"
	"time"
)

func validRecordParams() NewRecordParams {
	now := time.Date(2026, 12, 6, 11, 0, 0, 0, time.UTC)
	return NewRecordParams{
		ID: "recovery-1", RequestID: "request-1", DecisionID: "decision-1",
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		ExecutionID: "exec-1", NodeExecutionID: "node-exec-1", AssignmentID: "assignment-1",
		WorkerInstanceID: "worker-instance-1", Reason: "LEASE_EXPIRED", Message: "lease expired",
		Decision: DecisionManual, Status: RecordInProgress, PreviousFencingToken: 7,
		CreatedAt: now, DecidedAt: &now,
	}
}

func TestNewRecordValidatesManualDecision(t *testing.T) {
	params := validRecordParams()
	item, err := NewRecord(params)
	if err != nil {
		t.Fatalf("NewRecord() error = %v", err)
	}
	if item.Decision != DecisionManual || item.Status != RecordInProgress || item.DecidedAt == nil {
		t.Fatalf("record = %+v", item)
	}

	invalid := []func(*NewRecordParams){
		func(p *NewRecordParams) { p.ID = "" },
		func(p *NewRecordParams) { p.RequestID = "" },
		func(p *NewRecordParams) { p.DecisionID = "" },
		func(p *NewRecordParams) { p.TenantID = "" },
		func(p *NewRecordParams) { p.WorkflowID = "" },
		func(p *NewRecordParams) { p.RunID = "" },
		func(p *NewRecordParams) { p.ExecutionID = "" },
		func(p *NewRecordParams) { p.NodeExecutionID = "" },
		func(p *NewRecordParams) { p.AssignmentID = "" },
		func(p *NewRecordParams) { p.Reason = "" },
		func(p *NewRecordParams) { p.PreviousFencingToken = 0 },
		func(p *NewRecordParams) { p.CreatedAt = time.Time{} },
		func(p *NewRecordParams) { p.Status = "UNKNOWN" },
		func(p *NewRecordParams) { p.Decision = "UNKNOWN" },
	}
	for index, mutate := range invalid {
		params := validRecordParams()
		mutate(&params)
		if _, err := NewRecord(params); err == nil {
			t.Fatalf("case %d: expected validation error", index)
		}
	}
}

func TestNewRecordRequiresNewGenerationWhenCompleted(t *testing.T) {
	params := validRecordParams()
	params.Status = RecordCompleted
	params.Decision = DecisionRequeue
	now := time.Now().UTC()
	params.CompletedAt = &now
	if _, err := NewRecord(params); err == nil {
		t.Fatal("expected error without new assignment")
	}
	params.NewAssignmentID = "assignment-2"
	params.NewFencingToken = 8
	if _, err := NewRecord(params); err != nil {
		t.Fatalf("NewRecord() error = %v", err)
	}
}
