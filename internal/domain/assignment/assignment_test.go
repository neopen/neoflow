// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package assignment

import (
	"testing"
	"time"
)

func newAssignment(t *testing.T) *Assignment {
	t.Helper()
	now := time.Now().UTC()
	record, err := New(NewParams{
		ID: "assignment-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		RunID: "run-1", NodeExecutionID: "node-exec-1", NodeID: "a",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1",
		AgentVersion: "1.0.0", WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1",
		NeoTaskInstanceID: "neotask-1", Attempt: 1, FencingToken: 1, LeaseID: "lease-1",
		DispatchedAt: now, AcceptDeadlineAt: now.Add(time.Minute),
		LeaseExpiresAt: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return record
}

func TestAssignmentLifecycle(t *testing.T) {
	record := newAssignment(t)
	if record.Status != StatusPending || record.Lease.Status != LeaseActive {
		t.Fatalf("unexpected assignment: %+v", record)
	}
	now := time.Now().UTC()
	if err := record.Accept(now); err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	if record.Status != StatusAccepted || record.Revision != 2 {
		t.Fatalf("unexpected accepted assignment: %+v", record)
	}
	if err := record.Revoke(now); err != nil {
		t.Fatalf("Revoke() error = %v", err)
	}
	if record.Status != StatusRevoked || record.Lease.Status != LeaseRevoked {
		t.Fatalf("unexpected revoked assignment: %+v", record)
	}
	if err := record.Accept(now); err == nil {
		t.Fatal("expected error accepting revoked assignment")
	}
}

func TestAssignmentExpire(t *testing.T) {
	record := newAssignment(t)
	if err := record.Expire(time.Now().UTC()); err != nil {
		t.Fatalf("Expire() error = %v", err)
	}
	if record.Status != StatusExpired || record.Lease.Status != LeaseExpired {
		t.Fatalf("unexpected expired assignment: %+v", record)
	}
}

func TestAssignmentRejectsInvalidTimes(t *testing.T) {
	now := time.Now().UTC()
	_, err := New(NewParams{
		ID: "assignment-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		RunID: "run-1", NodeExecutionID: "node-exec-1", NodeID: "a",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1",
		AgentVersion: "1.0.0", WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1",
		NeoTaskInstanceID: "neotask-1", Attempt: 1, FencingToken: 1, LeaseID: "lease-1",
		DispatchedAt: now, AcceptDeadlineAt: now.Add(6 * time.Minute),
		LeaseExpiresAt: now.Add(5 * time.Minute),
	})
	if err == nil {
		t.Fatal("expected error when lease expires before accept deadline")
	}

	_, err = New(NewParams{
		ID: "assignment-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		RunID: "run-1", NodeExecutionID: "node-exec-1", NodeID: "a",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1",
		AgentVersion: "1.0.0", WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1",
		NeoTaskInstanceID: "neotask-1", Attempt: 1, FencingToken: 0, LeaseID: "lease-1",
		DispatchedAt: now, AcceptDeadlineAt: now.Add(time.Minute),
		LeaseExpiresAt: now.Add(5 * time.Minute),
	})
	if err == nil {
		t.Fatal("expected error for non-positive fencing token")
	}
}
