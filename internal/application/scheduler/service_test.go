// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package schedulerapp

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/contracts"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

const schedulerDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: scheduler-check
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

func testRegistry(t *testing.T) *contracts.Registry {
	t.Helper()
	dir := os.Getenv("NEOFLOW_CONTRACTS_DIR")
	if dir == "" {
		dir = filepath.Join("..", "..", "..", "..", "helpenx-community-contracts", "schemas")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Skipf("community contracts not available at %s: %v", dir, err)
	}
	registry, err := contracts.LoadRegistryWithProfile(dir, "neoflow")
	if err != nil {
		t.Fatalf("LoadRegistryWithProfile() error = %v", err)
	}
	return registry
}

type fixture struct {
	store     *memory.Store
	workflow  *workflowapp.Service
	scheduler *Service
	run       workflowapp.RunView
	now       time.Time
}

func newFixture(t *testing.T, advertisements string) *fixture {
	t.Helper()
	store := memory.NewStore()
	workflowService, err := workflowapp.NewService(store, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	created, err := workflowService.Create(context.Background(), workflowapp.CreateInput{
		TenantID: "tenant-1", Document: []byte(schedulerDocument),
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	view, err := workflowService.StartRun(context.Background(), "tenant-1", created.ID)
	if err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}

	now := time.Now().UTC()
	instance, err := registry.Register(registry.RegisterParams{
		WorkerInstanceID: "worker-instance-1", NeoTaskInstanceID: "neotask-1", WorkerID: "worker-1",
		RuntimeVersion: "1.4.0", RegistrationID: "registration-1", RegistrationHash: "hash",
		Advertisements: json.RawMessage(advertisements), RegisteredAt: now,
		ExpiresAt: now.Add(time.Hour), Now: now,
	})
	if err != nil {
		t.Fatalf("registry.Register() error = %v", err)
	}
	if _, err := instance.ApplyHeartbeat(instance.WorkerInstanceID, 1, registry.StatusReady, registry.HeartbeatLoad{}, now, now); err != nil {
		t.Fatalf("ApplyHeartbeat() error = %v", err)
	}
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workers().Create(ctx, instance)
	}); err != nil {
		t.Fatalf("create worker error = %v", err)
	}

	scheduler, err := NewService(store, idgen.UUIDv7{}, clock.System{}, "0.1.0", DefaultOptions())
	if err != nil {
		t.Fatalf("scheduler NewService() error = %v", err)
	}
	return &fixture{store: store, workflow: workflowService, scheduler: scheduler, run: view, now: now}
}

func TestDispatchOnceAssignsReadyNode(t *testing.T) {
	registry := testRegistry(t)
	fx := newFixture(t, `[{
		"advertisement_id": "ad-1",
		"worker_id": "worker-1",
		"worker_instance_id": "worker-instance-1",
		"agent_id": "agent-noop",
		"agent_version": "1.0.0",
		"advertisement_version": 1,
		"capabilities": [{"capability_type": "noop", "capability_version": "1.0.0"}],
		"reported_at": "2026-12-03T00:00:00Z"
	}]`)

	assigned, err := fx.scheduler.DispatchOnce(context.Background())
	if err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	if assigned != 1 {
		t.Fatalf("assigned = %d, want 1", assigned)
	}

	nodes, err := fx.workflow.GetRun(context.Background(), "tenant-1", fx.run.Run.WorkflowID, fx.run.Run.ID)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if nodes.Nodes[0].State != execution.NodeRunning || nodes.Nodes[0].Attempt != 1 || nodes.Nodes[0].FencingToken != 1 {
		t.Errorf("entry node = %+v", nodes.Nodes[0])
	}
	if nodes.Nodes[1].State != execution.NodePending {
		t.Errorf("dependent node = %+v", nodes.Nodes[1])
	}

	var dispatch []byte
	for _, message := range fx.store.OutboxMessages() {
		if message.Type == protocol.TypeExecutionAssign {
			dispatch = message.Payload
			if message.Topic != protocol.TopicExecutionAssignPrefix+"worker-instance-1" {
				t.Errorf("topic = %q", message.Topic)
			}
		}
	}
	if dispatch == nil {
		t.Fatal("missing execution.assign outbox message")
	}
	var document map[string]any
	if err := json.Unmarshal(dispatch, &document); err != nil {
		t.Fatalf("decode dispatch: %v", err)
	}
	if err := registry.Validate(protocol.SchemaAssignmentDispatch, document); err != nil {
		t.Fatalf("dispatch violates contract: %v", err)
	}

	assigned, err = fx.scheduler.DispatchOnce(context.Background())
	if err != nil {
		t.Fatalf("second DispatchOnce() error = %v", err)
	}
	if assigned != 0 {
		t.Fatalf("second assigned = %d, want 0", assigned)
	}
}

func TestDispatchCarriesRecoveryContext(t *testing.T) {
	registry := testRegistry(t)
	fx := newFixture(t, `[{
		"advertisement_id": "ad-1",
		"worker_id": "worker-1",
		"worker_instance_id": "worker-instance-1",
		"agent_id": "agent-noop",
		"agent_version": "1.0.0",
		"advertisement_version": 1,
		"capabilities": [{"capability_type": "noop", "capability_version": "1.0.0"}],
		"reported_at": "2026-12-03T00:00:00Z"
	}]`)

	checkpoint, err := recovery.NewCheckpoint(recovery.NewCheckpointParams{
		ID: "checkpoint-1", ExecutionID: "execution-previous", AssignmentID: "assignment-previous",
		NodeExecutionID: fx.run.Nodes[0].ID, RunID: fx.run.Run.ID, TenantID: "tenant-1",
		WorkflowID: fx.run.Run.WorkflowID, FencingToken: 1, Sequence: 2, StateVersion: 4,
		Resource:  json.RawMessage(`{"resource_id":"resource-1","resource_type":"OTHER"}`),
		CreatedAt: fx.now, ReceivedAt: fx.now,
	})
	if err != nil {
		t.Fatalf("NewCheckpoint() error = %v", err)
	}
	if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Checkpoints().Create(ctx, checkpoint)
	}); err != nil {
		t.Fatalf("Create checkpoint error = %v", err)
	}

	if assigned, err := fx.scheduler.DispatchOnce(context.Background()); err != nil || assigned != 1 {
		t.Fatalf("DispatchOnce() = %d, %v", assigned, err)
	}
	var payload []byte
	for _, message := range fx.store.OutboxMessages() {
		if message.Type == protocol.TypeExecutionAssign {
			payload = message.Payload
		}
	}
	if payload == nil {
		t.Fatal("missing execution.assign outbox message")
	}
	var document struct {
		Task struct {
			RecoveryContext map[string]any `json:"recovery_context"`
		} `json:"task"`
	}
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatalf("decode dispatch: %v", err)
	}
	context := document.Task.RecoveryContext
	if context["checkpoint_id"] != "checkpoint-1" || context["execution_id"] != "execution-previous" ||
		context["assignment_id"] != "assignment-previous" ||
		context["fencing_token"] != float64(1) || context["sequence"] != float64(2) {
		t.Fatalf("recovery context = %+v", context)
	}
	var contractDocument map[string]any
	if err := json.Unmarshal(payload, &contractDocument); err != nil {
		t.Fatalf("decode contract dispatch: %v", err)
	}
	if err := registry.Validate(protocol.SchemaAssignmentDispatch, contractDocument); err != nil {
		t.Fatalf("dispatch violates contract: %v", err)
	}
}

func TestDispatchSkipsWithoutMatchingWorker(t *testing.T) {
	fx := newFixture(t, `[{
		"advertisement_id": "ad-1",
		"worker_id": "worker-1",
		"worker_instance_id": "worker-instance-1",
		"agent_id": "agent-video",
		"agent_version": "1.0.0",
		"advertisement_version": 1,
		"capabilities": [{"capability_type": "video.generate", "capability_version": "1.0.0"}],
		"reported_at": "2026-12-03T00:00:00Z"
	}]`)

	assigned, err := fx.scheduler.DispatchOnce(context.Background())
	if err != nil {
		t.Fatalf("DispatchOnce() error = %v", err)
	}
	if assigned != 0 {
		t.Fatalf("assigned = %d, want 0", assigned)
	}
}
