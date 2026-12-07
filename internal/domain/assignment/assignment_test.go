// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package assignment

import (
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/domain/sandbox"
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

func TestAssignmentExpireLease(t *testing.T) {
	record := newAssignment(t)
	now := time.Now().UTC()
	if err := record.Accept(now); err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	if err := record.ExpireLease(now); err != nil {
		t.Fatalf("ExpireLease() error = %v", err)
	}
	if record.Status != StatusExpired || record.Lease.Status != LeaseExpired {
		t.Fatalf("unexpected expired lease assignment: %+v", record)
	}
	if err := record.ExpireLease(now); err == nil {
		t.Fatal("expected error expiring lease twice")
	}
}

func TestAssignmentRenewsLease(t *testing.T) {
	record := newAssignment(t)
	now := time.Now().UTC()
	if err := record.Accept(now); err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	original := record.Lease.ExpiresAt
	renewed := original.Add(2 * time.Minute)
	if err := record.RenewLease(renewed, now); err != nil {
		t.Fatalf("RenewLease() error = %v", err)
	}
	if !record.Lease.ExpiresAt.Equal(renewed) || record.Lease.RenewCount != 1 {
		t.Fatalf("lease = %+v", record.Lease)
	}
	if err := record.RenewLease(original, now); err == nil {
		t.Fatal("expected error when renewal does not extend lease")
	}
}

func TestAssignmentRejectsUntrustedWithoutSandbox(t *testing.T) {
	now := time.Now().UTC()
	_, err := New(NewParams{
		ID: "assignment-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		RunID: "run-1", NodeExecutionID: "node-exec-1", NodeID: "a",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1",
		AgentVersion: "1.0.0", WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1",
		NeoTaskInstanceID: "neotask-1", Attempt: 1, FencingToken: 1, LeaseID: "lease-1",
		ExecutionTrust: sandbox.Untrusted,
		DispatchedAt:   now, AcceptDeadlineAt: now.Add(time.Minute),
		LeaseExpiresAt: now.Add(5 * time.Minute),
	})
	if err == nil {
		t.Fatal("New() error = nil, want untrusted policy error")
	}
}

func TestAssignmentClonesSandboxPolicy(t *testing.T) {
	now := time.Now().UTC()
	policy := &sandbox.Policy{
		IsolationLevel: sandbox.IsolationContainer,
		Network: sandbox.NetworkPolicy{
			Mode:         sandbox.NetworkAllowlist,
			AllowedHosts: []string{"api.example.com"},
		},
		FileSystem: sandbox.FileSystemPolicy{Mode: sandbox.FileSystemReadOnlyInputs},
		Secrets:    sandbox.SecretsPolicy{Mode: sandbox.SecretsNone},
	}
	record, err := New(NewParams{
		ID: "assignment-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		RunID: "run-1", NodeExecutionID: "node-exec-1", NodeID: "a",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1",
		AgentVersion: "1.0.0", WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1",
		NeoTaskInstanceID: "neotask-1", Attempt: 1, FencingToken: 1, LeaseID: "lease-1",
		ExecutionTrust: sandbox.Untrusted, SandboxPolicy: policy,
		DispatchedAt: now, AcceptDeadlineAt: now.Add(time.Minute),
		LeaseExpiresAt: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	clone := record.Clone()
	clone.SandboxPolicy.Network.AllowedHosts[0] = "evil.example.com"
	if record.SandboxPolicy.Network.AllowedHosts[0] != "api.example.com" {
		t.Fatalf("clone mutation leaked into source: %v", record.SandboxPolicy.Network.AllowedHosts)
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
