// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package execution

import (
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/domain/sandbox"
)

func TestRunLifecycle(t *testing.T) {
	now := time.Now().UTC()
	run, err := NewRun(NewRunParams{
		ID: "run-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("NewRun() error = %v", err)
	}
	if run.State != RunRunning || run.Revision != 1 {
		t.Fatalf("unexpected run: %+v", run)
	}

	if err := run.Cancel(now.Add(time.Second)); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if run.State != RunCancelled || run.FinishedAt == nil || run.Revision != 3 {
		t.Fatalf("unexpected cancelled run: %+v", run)
	}
	if err := run.Cancel(now.Add(2 * time.Second)); err == nil {
		t.Fatal("expected error cancelling terminal run")
	}
}

func TestRunRejectsInvalidTransition(t *testing.T) {
	now := time.Now().UTC()
	run, err := NewRun(NewRunParams{
		ID: "run-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("NewRun() error = %v", err)
	}
	if err := run.TransitionTo(RunRunning, now); err == nil {
		t.Fatal("expected error transitioning RUNNING to RUNNING")
	}
}

func TestNodeLifecycle(t *testing.T) {
	now := time.Now().UTC()
	node, err := NewNode(NewNodeParams{
		ID: "node-exec-1", RunID: "run-1", NodeID: "a", TaskType: "noop",
		State: NodeReady, Now: now,
	})
	if err != nil {
		t.Fatalf("NewNode() error = %v", err)
	}
	if err := node.TransitionTo(NodeRunning, now); err != nil {
		t.Fatalf("TransitionTo(RUNNING) error = %v", err)
	}
	if node.StartedAt == nil || !node.StartedAt.Equal(now) {
		t.Fatalf("started_at = %v, want %v", node.StartedAt, now)
	}
	restarted := now.Add(2 * time.Minute)
	if err := node.ResetTimeout(restarted); err != nil {
		t.Fatalf("ResetTimeout() error = %v", err)
	}
	if node.StartedAt == nil || !node.StartedAt.Equal(restarted) {
		t.Fatalf("reset started_at = %v, want %v", node.StartedAt, restarted)
	}
	if err := node.TransitionTo(NodeSucceeded, now); err != nil {
		t.Fatalf("TransitionTo(SUCCEEDED) error = %v", err)
	}
	if err := node.ResetTimeout(now); err == nil {
		t.Fatal("expected error resetting timeout on terminal node")
	}
	if !node.State.Terminal() {
		t.Error("expected terminal node state")
	}

	pending, err := NewNode(NewNodeParams{
		ID: "node-exec-2", RunID: "run-1", NodeID: "b", TaskType: "noop",
		State: NodePending, Now: now,
	})
	if err != nil {
		t.Fatalf("NewNode() error = %v", err)
	}
	if err := pending.Cancel(now); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if pending.State != NodeCancelled {
		t.Errorf("state = %s, want CANCELLED", pending.State)
	}
	if err := pending.TransitionTo(NodeReady, now); err == nil {
		t.Fatal("expected error transitioning terminal node")
	}
}

func TestNodeRejectsUntrustedWithoutSandbox(t *testing.T) {
	_, err := NewNode(NewNodeParams{
		ID: "node-exec-1", RunID: "run-1", NodeID: "a", TaskType: "noop",
		ExecutionTrust: sandbox.Untrusted, State: NodeReady, Now: time.Now().UTC(),
	})
	if err == nil {
		t.Fatal("NewNode() error = nil, want untrusted policy error")
	}
}

func TestNodeClonesSandboxPolicy(t *testing.T) {
	policy := &sandbox.Policy{
		IsolationLevel: sandbox.IsolationContainer,
		Network: sandbox.NetworkPolicy{
			Mode:         sandbox.NetworkAllowlist,
			AllowedHosts: []string{"api.example.com"},
		},
		FileSystem: sandbox.FileSystemPolicy{Mode: sandbox.FileSystemReadOnlyInputs},
		Secrets:    sandbox.SecretsPolicy{Mode: sandbox.SecretsNone},
	}
	node, err := NewNode(NewNodeParams{
		ID: "node-exec-1", RunID: "run-1", NodeID: "a", TaskType: "noop",
		ExecutionTrust: sandbox.Untrusted, SandboxPolicy: policy,
		State: NodeReady, Now: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("NewNode() error = %v", err)
	}
	clone := node.Clone()
	clone.SandboxPolicy.Network.AllowedHosts[0] = "evil.example.com"
	if node.SandboxPolicy.Network.AllowedHosts[0] != "api.example.com" {
		t.Fatalf("clone mutation leaked into source: %v", node.SandboxPolicy.Network.AllowedHosts)
	}
}
