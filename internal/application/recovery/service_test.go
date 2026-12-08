// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package recoveryapp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/contracts"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/protocol"
)

type stubDispatcher struct {
	available bool
	assigned  *assignment.Assignment
}

func (d stubDispatcher) HasDispatchCandidate(context.Context, ports.Store, string, string) (bool, error) {
	return d.available, nil
}

func (d stubDispatcher) DispatchNodeInStore(context.Context, ports.Store, string) (*assignment.Assignment, bool, error) {
	if d.assigned == nil {
		return nil, false, nil
	}
	return d.assigned, true, nil
}

type recoveryFixture struct {
	store          *memory.Store
	service        *Service
	assignmentID   string
	executionID    string
	fencingToken   int64
	workerInstance string
}

func newRecoveryFixture(t *testing.T) *recoveryFixture {
	t.Helper()
	store := memory.NewStore()
	now := time.Now().UTC()

	item, err := workflow.New(workflow.NewParams{
		ID: "workflow-1", TenantID: "tenant-1", Name: "recovery-check",
		DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("workflow.New() error = %v", err)
	}
	if err := item.TransitionTo(workflow.StatusReady, now); err != nil {
		t.Fatalf("workflow transition error = %v", err)
	}
	run, err := execution.NewRun(execution.NewRunParams{
		ID: "run-1", TenantID: "tenant-1", WorkflowID: "workflow-1",
		DefinitionVersion: "1", Now: now,
	})
	if err != nil {
		t.Fatalf("execution.NewRun() error = %v", err)
	}
	node, err := execution.NewNode(execution.NewNodeParams{
		ID: "node-exec-1", RunID: "run-1", NodeID: "a", TaskType: "noop",
		State: execution.NodeReady, MaxAttempts: 3, Now: now,
	})
	if err != nil {
		t.Fatalf("execution.NewNode() error = %v", err)
	}
	if err := node.TransitionTo(execution.NodeRunning, now); err != nil {
		t.Fatalf("node transition error = %v", err)
	}
	node.FencingToken = 7

	record, err := assignment.New(assignment.NewParams{
		ID: "assignment-1", TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		NodeExecutionID: "node-exec-1", NodeID: "a", TaskID: "task-1", ExecutionID: "exec-1",
		AgentID: "agent-1", AgentVersion: "1.0.0", WorkerID: "worker-1",
		WorkerInstanceID: "worker-instance-1", NeoTaskInstanceID: "neotask-1",
		Attempt: 1, FencingToken: 7, LeaseID: "lease-1", DispatchedAt: now,
		AcceptDeadlineAt: now.Add(time.Minute), LeaseExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("assignment.New() error = %v", err)
	}
	if err := record.Accept(now); err != nil {
		t.Fatalf("assignment.Accept() error = %v", err)
	}

	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		if err := tx.Workflows().Create(ctx, item); err != nil {
			return err
		}
		if err := tx.Runs().Create(ctx, run); err != nil {
			return err
		}
		if err := tx.Nodes().CreateMany(ctx, []*execution.NodeExecution{node}); err != nil {
			return err
		}
		return tx.Assignments().Create(ctx, record)
	}); err != nil {
		t.Fatalf("seed store error = %v", err)
	}

	service, err := NewService(store, idgen.UUIDv7{}, clock.System{}, stubDispatcher{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	return &recoveryFixture{
		store: store, service: service, assignmentID: record.ID,
		executionID: record.ExecutionID, fencingToken: record.FencingToken,
		workerInstance: record.WorkerInstanceID,
	}
}

func checkpointInput(fx *recoveryFixture, id string, sequence, stateVersion int64) CheckpointInput {
	return CheckpointInput{
		ReportID: "report-" + id, CheckpointID: id, ExecutionID: fx.executionID,
		AssignmentID: fx.assignmentID, FencingToken: fx.fencingToken,
		Sequence: sequence, StateVersion: stateVersion,
		Resource:  json.RawMessage(`{"resource_id":"resource-1","resource_type":"OTHER"}`),
		CreatedAt: time.Now().UTC(),
	}
}

func loadCheckpoint(t *testing.T, store *memory.Store, id string) *recovery.Checkpoint {
	t.Helper()
	var item *recovery.Checkpoint
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		loaded, err := tx.Checkpoints().Get(ctx, id)
		item = loaded
		return err
	}); err != nil {
		t.Fatalf("load checkpoint: %v", err)
	}
	return item
}

func outboxAcks(t *testing.T, store *memory.Store) []map[string]any {
	t.Helper()
	messages := store.OutboxMessages()
	acks := make([]map[string]any, 0, len(messages))
	for _, message := range messages {
		if message.Type != protocol.TypeCheckpointAck {
			continue
		}
		if message.Topic != protocol.TopicExecutionCheckpointAckPrefix+"worker-instance-1" {
			t.Fatalf("ack topic = %q", message.Topic)
		}
		var document map[string]any
		if err := json.Unmarshal(message.Payload, &document); err != nil {
			t.Fatalf("decode ack: %v", err)
		}
		if registry := contractRegistry(t); registry != nil {
			if err := registry.Validate(protocol.SchemaCheckpointAck, document); err != nil {
				t.Fatalf("ack violates %s: %v", protocol.SchemaCheckpointAck, err)
			}
		}
		acks = append(acks, document)
	}
	return acks
}

func contractRegistry(t *testing.T) *contracts.Registry {
	t.Helper()
	dir := os.Getenv("NEOFLOW_CONTRACTS_DIR")
	if dir == "" {
		dir = filepath.Join("..", "..", "..", "..", "helpenx-community-contracts", "schemas")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Logf("community contracts not available at %s: %v", dir, err)
		return nil
	}
	registry, err := contracts.LoadRegistryWithProfile(dir, "neoflow")
	if err != nil {
		t.Fatalf("LoadRegistryWithProfile() error = %v", err)
	}
	return registry
}

func TestHandleCheckpointPersistsAndAcknowledges(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()

	result, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-1", 1, 3))
	if err != nil {
		t.Fatalf("HandleCheckpoint() error = %v", err)
	}
	if !result.Applied || result.Status != checkpointStatusAccepted {
		t.Fatalf("result = %+v", result)
	}
	saved := loadCheckpoint(t, fx.store, "checkpoint-1")
	if saved.FencingToken != fx.fencingToken || saved.Sequence != 1 || saved.StateVersion != 3 {
		t.Fatalf("saved checkpoint = %+v", saved)
	}
	if saved.NodeExecutionID != "node-exec-1" {
		t.Fatalf("saved node execution = %s", saved.NodeExecutionID)
	}

	acks := outboxAcks(t, fx.store)
	if len(acks) != 1 || acks[0]["status"] != checkpointStatusAccepted ||
		acks[0]["report_id"] != "report-checkpoint-1" || acks[0]["checkpoint_id"] != "checkpoint-1" {
		t.Fatalf("acks = %+v", acks)
	}

	duplicate := checkpointInput(fx, "checkpoint-1", 1, 3)
	duplicate.ReportID = "report-duplicate"
	result, err = fx.service.HandleCheckpoint(ctx, duplicate)
	if err != nil || !result.Applied || result.Status != checkpointStatusAccepted {
		t.Fatalf("duplicate = %+v, %v", result, err)
	}
	if acks := outboxAcks(t, fx.store); len(acks) != 2 {
		t.Fatalf("acks after duplicate = %+v", acks)
	}

	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		record, err := tx.Assignments().Get(ctx, fx.assignmentID)
		if err != nil {
			return err
		}
		expected := record.Revision
		if err := record.ExpireLease(time.Now().UTC()); err != nil {
			return err
		}
		return tx.Assignments().Update(ctx, record, expected)
	}); err != nil {
		t.Fatalf("expire assignment error = %v", err)
	}
	replayed := checkpointInput(fx, "checkpoint-1", 1, 3)
	replayed.ReportID = "report-replayed"
	result, err = fx.service.HandleCheckpoint(ctx, replayed)
	if err != nil || !result.Applied || result.Status != checkpointStatusAccepted {
		t.Fatalf("replayed accepted checkpoint = %+v, %v", result, err)
	}
}

func TestHandleCheckpointRejectsStaleAndConflictingReports(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	if _, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-2", 2, 4)); err != nil {
		t.Fatalf("first checkpoint error = %v", err)
	}

	stale, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-1", 1, 3))
	if err != nil {
		t.Fatalf("stale error = %v", err)
	}
	if stale.Status != checkpointStatusRejected || stale.ErrorCode != codeCheckpointStale || stale.Applied {
		t.Fatalf("stale result = %+v", stale)
	}

	conflict := checkpointInput(fx, "checkpoint-2", 2, 5)
	conflict.ReportID = "report-conflict"
	rejected, err := fx.service.HandleCheckpoint(ctx, conflict)
	if err != nil {
		t.Fatalf("conflict error = %v", err)
	}
	if rejected.Status != checkpointStatusRejected || rejected.ErrorCode != codeCheckpointConflict {
		t.Fatalf("conflict result = %+v", rejected)
	}

	acks := outboxAcks(t, fx.store)
	if len(acks) != 3 {
		t.Fatalf("ack count = %d", len(acks))
	}
	last := acks[len(acks)-1]
	if last["status"] != checkpointStatusRejected {
		t.Fatalf("last ack = %+v", last)
	}
	errorDocument, ok := last["error"].(map[string]any)
	if !ok || errorDocument["error_code"] != codeCheckpointConflict {
		t.Fatalf("ack error = %+v", last["error"])
	}
	classification, ok := errorDocument["classification"].(map[string]any)
	if !ok || classification["retryable"] != false {
		t.Fatalf("classification = %+v", errorDocument["classification"])
	}
}

func TestHandleCheckpointRejectsStaleFencingAndInactiveAssignment(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()

	input := checkpointInput(fx, "checkpoint-1", 1, 1)
	input.FencingToken++
	result, err := fx.service.HandleCheckpoint(ctx, input)
	if err != nil {
		t.Fatalf("fencing error = %v", err)
	}
	if result.ErrorCode != codeFencingTokenMismatch || result.Status != checkpointStatusRejected {
		t.Fatalf("fencing result = %+v", result)
	}

	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		record, err := tx.Assignments().Get(ctx, fx.assignmentID)
		if err != nil {
			return err
		}
		expected := record.Revision
		if err := record.ExpireLease(time.Now().UTC()); err != nil {
			return err
		}
		return tx.Assignments().Update(ctx, record, expected)
	}); err != nil {
		t.Fatalf("expire assignment error = %v", err)
	}
	result, err = fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-2", 2, 2))
	if err != nil {
		t.Fatalf("inactive error = %v", err)
	}
	if result.ErrorCode != codeAssignmentNotActive || result.Status != checkpointStatusRejected {
		t.Fatalf("inactive result = %+v", result)
	}
}

func TestHandleCheckpointUnknownAssignmentIsPermanent(t *testing.T) {
	fx := newRecoveryFixture(t)
	input := checkpointInput(fx, "checkpoint-1", 1, 1)
	input.AssignmentID = "missing-assignment"
	_, err := fx.service.HandleCheckpoint(context.Background(), input)
	if !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("error = %v, want ErrInvalidMessage", err)
	}
	if acks := outboxAcks(t, fx.store); len(acks) != 0 {
		t.Fatalf("acks = %+v", acks)
	}
}

func recoveryInput(fx *recoveryFixture, requestID string) RecoveryRequestInput {
	return RecoveryRequestInput{
		RequestID: requestID, ExecutionID: fx.executionID, NodeExecutionID: "node-exec-1",
		AssignmentID: fx.assignmentID, WorkerInstanceID: "worker-instance-1",
		Reason: "LEASE_EXPIRED", Message: "worker lease expired", RequestedAt: time.Now().UTC(),
	}
}

func loadRecovery(t *testing.T, store *memory.Store, requestID string) *recovery.Record {
	t.Helper()
	var item *recovery.Record
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		loaded, err := tx.Recoveries().GetByRequestID(ctx, requestID)
		item = loaded
		return err
	}); err != nil {
		t.Fatalf("load recovery: %v", err)
	}
	return item
}

func outboxDecisions(t *testing.T, store *memory.Store) []map[string]any {
	t.Helper()
	messages := store.OutboxMessages()
	decisions := make([]map[string]any, 0, len(messages))
	for _, message := range messages {
		if message.Type != protocol.TypeRecoveryDecided {
			continue
		}
		if message.Topic != protocol.TopicExecutionRecoveryDecisionPrefix+"worker-instance-1" {
			t.Fatalf("decision topic = %q", message.Topic)
		}
		var document map[string]any
		if err := json.Unmarshal(message.Payload, &document); err != nil {
			t.Fatalf("decode decision: %v", err)
		}
		if registry := contractRegistry(t); registry != nil {
			if err := registry.Validate(protocol.SchemaRecoveryDecision, document); err != nil {
				t.Fatalf("decision violates %s: %v", protocol.SchemaRecoveryDecision, err)
			}
		}
		decisions = append(decisions, document)
	}
	return decisions
}

func TestHandleRecoveryRequestRecordsManualDecision(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()

	result, err := fx.service.HandleRecoveryRequest(ctx, recoveryInput(fx, "request-1"))
	if err != nil {
		t.Fatalf("HandleRecoveryRequest() error = %v", err)
	}
	if !result.Applied || result.Decision != recovery.DecisionManual || result.Status != recovery.RecordInProgress {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "request-1")
	if saved.Decision != recovery.DecisionManual || saved.Status != recovery.RecordInProgress ||
		saved.ReplaySafety != registry.ReplayUnknown ||
		saved.PreviousFencingToken != fx.fencingToken || saved.DecisionID != result.DecisionID {
		t.Fatalf("saved recovery = %+v", saved)
	}

	decisions := outboxDecisions(t, fx.store)
	if len(decisions) != 1 || decisions[0]["decision"] != string(recovery.DecisionManual) ||
		decisions[0]["request_id"] != "request-1" {
		t.Fatalf("decisions = %+v", decisions)
	}

	duplicate, err := fx.service.HandleRecoveryRequest(ctx, recoveryInput(fx, "request-1"))
	if err != nil || duplicate.Applied || duplicate.DecisionID != result.DecisionID {
		t.Fatalf("duplicate = %+v, %v", duplicate, err)
	}
	decisions = outboxDecisions(t, fx.store)
	if len(decisions) != 2 || decisions[1]["decision_id"] != decisions[0]["decision_id"] {
		t.Fatalf("decisions after duplicate = %+v", decisions)
	}
}

func TestHandleRecoveryRequestAutoRequeuesSafeAgent(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	worker := &registry.WorkerInstance{
		WorkerInstanceID: fx.workerInstance, NeoTaskInstanceID: "neotask-1", WorkerID: "worker-1",
		RuntimeVersion: "1.0.0", RegistrationID: "registration-1", RegistrationHash: "hash",
		Status: registry.StatusReady,
		Advertisements: json.RawMessage(
			`[{"agent_id":"agent-1","agent_version":"1.0.0","replay_safety":"SAFE"}]`),
		RegisteredAt: now, LastHeartbeatAt: now, ExpiresAt: now.Add(time.Hour),
		Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Workers().Create(ctx, worker)
	}); err != nil {
		t.Fatalf("seed worker error = %v", err)
	}

	assigned := &assignment.Assignment{
		ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1",
	}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{},
		stubDispatcher{available: true, assigned: assigned})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	result, err := service.HandleRecoveryRequest(ctx, recoveryInput(fx, "request-requeue"))
	if err != nil {
		t.Fatalf("HandleRecoveryRequest() error = %v", err)
	}
	if !result.Applied || result.Decision != recovery.DecisionRequeue ||
		result.Status != recovery.RecordCompleted ||
		result.NewAssignmentID != "assignment-2" || result.NewFencingToken != 8 {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "request-requeue")
	if saved.ReplaySafety != registry.ReplaySafe || saved.Decision != recovery.DecisionRequeue ||
		saved.NewAssignmentID != "assignment-2" || saved.NewFencingToken != 8 {
		t.Fatalf("saved recovery = %+v", saved)
	}

	decisions := outboxDecisions(t, fx.store)
	if len(decisions) != 1 || decisions[0]["decision"] != string(recovery.DecisionRequeue) ||
		decisions[0]["new_assignment_id"] != "assignment-2" ||
		decisions[0]["new_fencing_token"] != float64(8) {
		t.Fatalf("decisions = %+v", decisions)
	}
}

func TestReconcileWorkerRequeuesSafeAcceptedAssignment(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()

	worker := &registry.WorkerInstance{
		WorkerInstanceID: fx.workerInstance, NeoTaskInstanceID: "neotask-1", WorkerID: "worker-1",
		RuntimeVersion: "1.0.0", RegistrationID: "registration-1", RegistrationHash: "hash",
		Status: registry.StatusUnavailable,
		Advertisements: json.RawMessage(
			`[{"agent_id":"agent-1","agent_version":"1.0.0","replay_safety":"SAFE"}]`),
		RegisteredAt: now, LastHeartbeatAt: now, ExpiresAt: now.Add(-time.Minute),
		Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Workers().Create(ctx, worker)
	}); err != nil {
		t.Fatalf("seed worker error = %v", err)
	}
	assigned := &assignment.Assignment{ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1"}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{},
		stubDispatcher{available: true, assigned: assigned})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	summary, err := service.ReconcileWorker(ctx, fx.workerInstance)
	if err != nil {
		t.Fatalf("ReconcileWorker() error = %v", err)
	}
	if summary.Assignments != 1 || summary.Requeued != 1 || summary.Manual != 0 || summary.Failed != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	saved := loadRecovery(t, fx.store, "reconcile-"+fx.assignmentID)
	if saved.Decision != recovery.DecisionRequeue || saved.Reason != "WORKER_UNREACHABLE" ||
		saved.NewAssignmentID != "assignment-2" || saved.NewFencingToken != 8 {
		t.Fatalf("saved recovery = %+v", saved)
	}
	decisions := outboxDecisions(t, fx.store)
	if len(decisions) != 1 || decisions[0]["decision"] != string(recovery.DecisionRequeue) {
		t.Fatalf("decisions = %+v", decisions)
	}

	repeated, err := service.ReconcileWorker(ctx, fx.workerInstance)
	if err != nil {
		t.Fatalf("repeated ReconcileWorker() error = %v", err)
	}
	if repeated.Assignments != 0 || repeated.Requeued != 0 {
		t.Fatalf("repeated summary = %+v", repeated)
	}
}

func TestReconcileInventoryRequeuesMissingAssignment(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)

	assigned := &assignment.Assignment{ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1"}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{},
		stubDispatcher{available: true, assigned: assigned})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	result, err := service.ReconcileInventory(ctx, InventoryInput{
		InventoryID: "inventory-1", WorkerInstanceID: fx.workerInstance,
		ReportedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("ReconcileInventory() error = %v", err)
	}
	if result.Assignments != 1 || result.Missing != 1 || result.Requeued != 1 || result.Failed != 0 {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "inventory-"+fx.assignmentID)
	if saved.Decision != recovery.DecisionRequeue || saved.NewAssignmentID != "assignment-2" {
		t.Fatalf("saved recovery = %+v", saved)
	}
	decisions := outboxDecisions(t, fx.store)
	if len(decisions) != 1 || decisions[0]["decision"] != string(recovery.DecisionRequeue) {
		t.Fatalf("decisions = %+v", decisions)
	}
}

func TestReconcileInventoryNeverAutoReplaysTerminalExecution(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)

	assigned := &assignment.Assignment{ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1"}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{},
		stubDispatcher{available: true, assigned: assigned})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	result, err := service.ReconcileInventory(ctx, InventoryInput{
		InventoryID: "inventory-1", WorkerInstanceID: fx.workerInstance,
		ReportedAt: time.Now().UTC(),
		Executions: []InventoryExecution{{
			TaskID: "task-1", ExecutionID: fx.executionID, AssignmentID: fx.assignmentID,
			FencingToken: fx.fencingToken, State: "SUCCEEDED",
		}},
	})
	if err != nil {
		t.Fatalf("ReconcileInventory() error = %v", err)
	}
	if result.Terminal != 1 || result.Manual != 1 || result.Requeued != 0 {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "inventory-"+fx.assignmentID)
	if saved.Decision != recovery.DecisionManual || saved.Status != recovery.RecordInProgress ||
		saved.NewAssignmentID != "" {
		t.Fatalf("saved recovery = %+v", saved)
	}
	var status assignment.Status
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		record, err := tx.Assignments().Get(ctx, fx.assignmentID)
		if err != nil {
			return err
		}
		status = record.Status
		return nil
	}); err != nil {
		t.Fatalf("load assignment: %v", err)
	}
	if status != assignment.StatusAccepted {
		t.Fatalf("assignment status = %s, want ACCEPTED", status)
	}
}

func TestReconcileInventoryManualForGenerationMismatch(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)

	result, err := fx.service.ReconcileInventory(ctx, InventoryInput{
		InventoryID: "inventory-1", WorkerInstanceID: fx.workerInstance,
		ReportedAt: time.Now().UTC(),
		Executions: []InventoryExecution{{
			TaskID: "task-1", ExecutionID: fx.executionID, AssignmentID: fx.assignmentID,
			FencingToken: fx.fencingToken + 1, State: "RUNNING",
		}},
	})
	if err != nil {
		t.Fatalf("ReconcileInventory() error = %v", err)
	}
	if result.Mismatched != 1 || result.Manual != 1 {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "inventory-"+fx.assignmentID)
	if saved.Decision != recovery.DecisionManual || saved.ReplaySafety != registry.ReplaySafe {
		t.Fatalf("saved recovery = %+v", saved)
	}
}

func TestReconcileInventoryRejectsUnknownWorker(t *testing.T) {
	fx := newRecoveryFixture(t)
	_, err := fx.service.ReconcileInventory(context.Background(), InventoryInput{
		InventoryID: "inventory-1", WorkerInstanceID: "missing-worker",
		ReportedAt: time.Now().UTC(),
	})
	if !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("error = %v, want ErrInvalidMessage", err)
	}
}

func seedSafeWorker(t *testing.T, fx *recoveryFixture, status registry.Status) {
	t.Helper()
	now := time.Now().UTC()
	worker := &registry.WorkerInstance{
		WorkerInstanceID: fx.workerInstance, NeoTaskInstanceID: "neotask-1", WorkerID: "worker-1",
		RuntimeVersion: "1.0.0", RegistrationID: "registration-1", RegistrationHash: "hash",
		Status: status,
		Advertisements: json.RawMessage(
			`[{"agent_id":"agent-1","agent_version":"1.0.0","replay_safety":"SAFE"}]`),
		RegisteredAt: now, LastHeartbeatAt: now, ExpiresAt: now.Add(time.Hour),
		Revision: 1, CreatedAt: now, UpdatedAt: now,
	}
	if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Workers().Create(ctx, worker)
	}); err != nil {
		t.Fatalf("seed worker error = %v", err)
	}
}

func TestHandleRecoveryRequestAbortsTerminalExecution(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		run, err := tx.Runs().Get(context.Background(), "tenant-1", "workflow-1", "run-1")
		if err != nil {
			return err
		}
		expected := run.Revision
		if err := run.Finish(execution.RunFailed, now); err != nil {
			return err
		}
		return tx.Runs().Update(ctx, run, expected)
	}); err != nil {
		t.Fatalf("finish run error = %v", err)
	}

	result, err := fx.service.HandleRecoveryRequest(ctx, recoveryInput(fx, "request-abort"))
	if err != nil {
		t.Fatalf("HandleRecoveryRequest() error = %v", err)
	}
	if result.Decision != recovery.DecisionAbort || result.Status != recovery.RecordAborted {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "request-abort")
	if saved.CompletedAt == nil {
		t.Fatalf("saved recovery = %+v", saved)
	}
	decisions := outboxDecisions(t, fx.store)
	if len(decisions) != 1 || decisions[0]["decision"] != string(recovery.DecisionAbort) {
		t.Fatalf("decisions = %+v", decisions)
	}
}

func TestHandleRecoveryRequestRejectsMismatchedAssignment(t *testing.T) {
	fx := newRecoveryFixture(t)
	input := recoveryInput(fx, "request-mismatch")
	input.WorkerInstanceID = "other-worker"
	_, err := fx.service.HandleRecoveryRequest(context.Background(), input)
	if !errors.Is(err, ports.ErrInvalidMessage) {
		t.Fatalf("error = %v, want ErrInvalidMessage", err)
	}
	if decisions := outboxDecisions(t, fx.store); len(decisions) != 0 {
		t.Fatalf("decisions = %+v", decisions)
	}
}
