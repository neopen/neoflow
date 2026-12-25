// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package schedulerapp

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/protocol"
)

func testPolicy() *sandbox.Policy {
	return &sandbox.Policy{
		IsolationLevel: sandbox.IsolationContainer,
		Network:        sandbox.NetworkPolicy{Mode: sandbox.NetworkDenyAll},
		FileSystem:     sandbox.FileSystemPolicy{Mode: sandbox.FileSystemReadOnlyInputs},
		Secrets:        sandbox.SecretsPolicy{Mode: sandbox.SecretsNone},
	}
}

func sandboxWorker(support string) *registry.WorkerInstance {
	return &registry.WorkerInstance{
		WorkerInstanceID:  "worker-1",
		NeoTaskInstanceID: "neotask-1",
		WorkerID:          "worker",
		Status:            registry.StatusReady,
		Advertisements: json.RawMessage(
			`[{"agent_id":"agent-1","agent_version":"1.0.0","capabilities":[{"capability_type":"code"}]}]`,
		),
		SandboxSupport: json.RawMessage(support),
	}
}

func TestSelectWorkerRequiresSandboxSupport(t *testing.T) {
	node := &execution.NodeExecution{
		TaskType:      "code",
		SandboxPolicy: testPolicy(),
	}
	counts := map[string]int{}

	if got := selectWorker([]*registry.WorkerInstance{sandboxWorker("")}, counts, node, 10); got != nil {
		t.Fatal("selectWorker() = candidate for worker without sandbox support")
	}

	processOnly := `{
		"supported_isolation_levels": ["PROCESS"],
		"supported_network_modes": ["DENY_ALL"],
		"supported_file_system_modes": ["READ_ONLY_INPUTS"],
		"supported_secrets_modes": ["NONE"]
	}`
	if got := selectWorker([]*registry.WorkerInstance{sandboxWorker(processOnly)}, counts, node, 10); got != nil {
		t.Fatal("selectWorker() = candidate for insufficient isolation level")
	}

	container := `{
		"supported_isolation_levels": ["CONTAINER"],
		"supported_network_modes": ["DENY_ALL"],
		"supported_file_system_modes": ["READ_ONLY_INPUTS"],
		"supported_secrets_modes": ["NONE"]
	}`
	if got := selectWorker([]*registry.WorkerInstance{sandboxWorker(container)}, counts, node, 10); got == nil {
		t.Fatal("selectWorker() = nil for matching sandbox support")
	}
}

func TestSelectWorkerUsesReportedCapacity(t *testing.T) {
	node := &execution.NodeExecution{TaskType: "code"}
	worker := sandboxWorker("")
	worker.ActiveExecutionCount = 1
	worker.QueuedExecutionCount = 1
	counts := map[string]int{}

	if got := selectWorker([]*registry.WorkerInstance{worker}, counts, node, 2); got != nil {
		t.Fatal("selectWorker() = candidate although reported load reached capacity")
	}
	if got := selectWorker([]*registry.WorkerInstance{worker}, counts, node, 3); got == nil {
		t.Fatal("selectWorker() = nil although reported load is below capacity")
	}

	counts[worker.WorkerInstanceID] = 3
	if got := selectWorker([]*registry.WorkerInstance{worker}, counts, node, 3); got != nil {
		t.Fatal("selectWorker() = candidate although active assignments reached capacity")
	}
}

func TestBuildDispatchCarriesSandboxPolicy(t *testing.T) {
	now := time.Now().UTC()
	policy := testPolicy()
	record := &assignment.Assignment{
		ID: "assignment-1", RunID: "run-1", NodeID: "node-a", NodeExecutionID: "node-exec-1",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1", AgentVersion: "1.0.0",
		ExecutionTrust: sandbox.Untrusted, SandboxPolicy: policy,
		WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1", NeoTaskInstanceID: "neotask-1",
		Attempt: 1, DispatchedAt: now, AcceptDeadlineAt: now.Add(time.Minute),
		Lease: assignment.Lease{
			ID: "lease-1", FencingToken: 1, Status: assignment.LeaseActive,
			IssuedAt: now, ExpiresAt: now.Add(5 * time.Minute),
		},
	}
	node := &execution.NodeExecution{NodeID: "node-a", TaskType: "code"}
	run := &execution.Run{ID: "run-1", WorkflowID: "workflow-1"}

	payload, err := buildDispatch(record, node, run, nil, "0.1.0", time.Minute, now)
	if err != nil {
		t.Fatalf("buildDispatch() error = %v", err)
	}

	var document struct {
		Assignment struct {
			ExecutionTrust sandbox.TrustLevel `json:"execution_trust"`
			SandboxPolicy  *sandbox.Policy    `json:"sandbox_policy"`
		} `json:"assignment"`
		Task struct {
			ExecutionTrust sandbox.TrustLevel `json:"execution_trust"`
			SandboxPolicy  *sandbox.Policy    `json:"sandbox_policy"`
			TaskOrigin     string             `json:"task_origin"`
		} `json:"task"`
	}
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if document.Task.TaskOrigin != protocol.TaskOriginNeoFlow {
		t.Fatalf("task_origin = %q, want %q", document.Task.TaskOrigin, protocol.TaskOriginNeoFlow)
	}
	if document.Assignment.ExecutionTrust != sandbox.Untrusted ||
		document.Task.ExecutionTrust != sandbox.Untrusted {
		t.Fatalf("trust = %q/%q, want UNTRUSTED", document.Assignment.ExecutionTrust, document.Task.ExecutionTrust)
	}
	if document.Assignment.SandboxPolicy == nil || document.Task.SandboxPolicy == nil ||
		document.Assignment.SandboxPolicy.IsolationLevel != sandbox.IsolationContainer {
		t.Fatalf("sandbox policy = %+v/%+v, want CONTAINER", document.Assignment.SandboxPolicy, document.Task.SandboxPolicy)
	}
	var contractDocument map[string]any
	if err := json.Unmarshal(payload, &contractDocument); err != nil {
		t.Fatalf("decode dispatch: %v", err)
	}
	if err := testRegistry(t).Validate(protocol.SchemaAssignmentDispatch, contractDocument); err != nil {
		t.Fatalf("sandboxed dispatch violates contract: %v", err)
	}
}

func TestBuildDispatchOmitsSandboxForTrustedTasks(t *testing.T) {
	now := time.Now().UTC()
	record := &assignment.Assignment{
		ID: "assignment-1", RunID: "run-1", NodeID: "node-a", NodeExecutionID: "node-exec-1",
		TaskID: "task-1", ExecutionID: "execution-1", AgentID: "agent-1", AgentVersion: "1.0.0",
		WorkerID: "worker-1", WorkerInstanceID: "worker-instance-1", NeoTaskInstanceID: "neotask-1",
		Attempt: 1, DispatchedAt: now, AcceptDeadlineAt: now.Add(time.Minute),
		Lease: assignment.Lease{
			ID: "lease-1", FencingToken: 1, Status: assignment.LeaseActive,
			IssuedAt: now, ExpiresAt: now.Add(5 * time.Minute),
		},
	}
	payload, err := buildDispatch(record, &execution.NodeExecution{NodeID: "node-a", TaskType: "code"}, &execution.Run{
		ID: "run-1", WorkflowID: "workflow-1",
	}, nil, "0.1.0", time.Minute, now)
	if err != nil {
		t.Fatalf("buildDispatch() error = %v", err)
	}
	var document map[string]map[string]json.RawMessage
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if _, exists := document["assignment"]["sandbox_policy"]; exists {
		t.Fatal("assignment payload unexpectedly contains sandbox_policy")
	}
	if _, exists := document["task"]["execution_trust"]; exists {
		t.Fatal("task payload unexpectedly contains execution_trust")
	}
}
