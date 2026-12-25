// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package recoveryapp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

type countingDispatcher struct {
	available     bool
	assigned      *assignment.Assignment
	dispatchCalls int
}

func (d *countingDispatcher) HasDispatchCandidate(context.Context, ports.Store, string, string) (bool, error) {
	return d.available, nil
}

func (d *countingDispatcher) DispatchNodeInStore(context.Context, ports.Store, string) (*assignment.Assignment, bool, error) {
	d.dispatchCalls++
	if d.assigned == nil {
		return nil, false, nil
	}
	return d.assigned, true, nil
}

type stubRunAborter struct {
	calls  int
	runID  string
	reason string
	err    error
}

func (a *stubRunAborter) FailRunForManualRecovery(_ context.Context, _ ports.Store, runID, reason string) error {
	a.calls++
	a.runID = runID
	a.reason = reason
	return a.err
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

func loadRecoveryByID(t *testing.T, store *memory.Store, recoveryID string) *recovery.Record {
	t.Helper()
	var item *recovery.Record
	if err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		loaded, err := tx.Recoveries().Get(ctx, recoveryID)
		item = loaded
		return err
	}); err != nil {
		t.Fatalf("load recovery by id: %v", err)
	}
	return item
}

func seedManualRecovery(t *testing.T, fx *recoveryFixture, recoveryID, requestID string) *recovery.Record {
	t.Helper()
	now := time.Now().UTC()
	item, err := recovery.NewRecord(recovery.NewRecordParams{
		ID: recoveryID, RequestID: requestID, DecisionID: "decision-" + recoveryID,
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		ExecutionID: fx.executionID, NodeExecutionID: "node-exec-1", AssignmentID: fx.assignmentID,
		WorkerInstanceID: fx.workerInstance, Reason: "MANUAL", Message: "manual inspection",
		Decision: recovery.DecisionManual, Status: recovery.RecordInProgress,
		ReplaySafety: registry.ReplaySafe, PreviousFencingToken: fx.fencingToken,
		CreatedAt: now, DecidedAt: &now,
	})
	if err != nil {
		t.Fatalf("recovery.NewRecord() error = %v", err)
	}
	if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		return tx.Recoveries().Create(ctx, item)
	}); err != nil {
		t.Fatalf("seed manual recovery error = %v", err)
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

func TestHandleCheckpointSupersedesPreviousAndRejectsStateVersionRegression(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	if _, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-1", 1, 3)); err != nil {
		t.Fatalf("first checkpoint error = %v", err)
	}
	if _, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-2", 2, 5)); err != nil {
		t.Fatalf("second checkpoint error = %v", err)
	}
	old := loadCheckpoint(t, fx.store, "checkpoint-1")
	if old.Status != recovery.CheckpointSuperseded || old.SupersededBy != "checkpoint-2" {
		t.Fatalf("old checkpoint = %+v", old)
	}
	var latest *recovery.Checkpoint
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Checkpoints().LatestByNodeExecution(ctx, "node-exec-1")
		latest = item
		return err
	}); err != nil {
		t.Fatalf("LatestByNodeExecution() error = %v", err)
	}
	if latest.ID != "checkpoint-2" || latest.Status != recovery.CheckpointActive {
		t.Fatalf("latest checkpoint = %+v", latest)
	}

	regressed, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-3", 3, 4))
	if err != nil {
		t.Fatalf("regressed checkpoint error = %v", err)
	}
	if regressed.Status != checkpointStatusRejected || regressed.ErrorCode != codeCheckpointVersion {
		t.Fatalf("regressed result = %+v", regressed)
	}
}

func TestHandleRecoveryRequestManualWhenCheckpointIncompatible(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)
	now := time.Now().UTC()
	foreign, err := recovery.NewCheckpoint(recovery.NewCheckpointParams{
		ID: "checkpoint-foreign", ExecutionID: fx.executionID, AssignmentID: fx.assignmentID,
		NodeExecutionID: "node-exec-1", RunID: "other-run", TenantID: "tenant-1",
		WorkflowID: "workflow-1", FencingToken: fx.fencingToken, Sequence: 1, StateVersion: 2,
		Resource:  json.RawMessage(`{"resource_id":"resource-foreign","resource_type":"OTHER"}`),
		CreatedAt: now, ReceivedAt: now,
	})
	if err != nil {
		t.Fatalf("recovery.NewCheckpoint() error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Checkpoints().Create(ctx, foreign)
	}); err != nil {
		t.Fatalf("create checkpoint error = %v", err)
	}
	assigned := &assignment.Assignment{ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1"}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{},
		stubDispatcher{available: true, assigned: assigned})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	result, err := service.HandleRecoveryRequest(ctx, recoveryInput(fx, "request-checkpoint"))
	if err != nil {
		t.Fatalf("HandleRecoveryRequest() error = %v", err)
	}
	if result.Decision != recovery.DecisionManual || result.CheckpointID != "checkpoint-foreign" {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "request-checkpoint")
	if saved.Decision != recovery.DecisionManual ||
		!strings.Contains(saved.Message, "checkpoint incompatible") {
		t.Fatalf("saved recovery = %+v", saved)
	}
}

func TestHandleRecoveryRequestOpenManualBlocksAutoRequeue(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)
	assigned := &assignment.Assignment{ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1"}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{},
		stubDispatcher{available: true, assigned: assigned})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	first := recoveryInput(fx, "request-manual")
	first.ForceManual = true
	if result, err := service.HandleRecoveryRequest(ctx, first); err != nil ||
		result.Decision != recovery.DecisionManual {
		t.Fatalf("first result = %+v, %v", result, err)
	}
	second, err := service.HandleRecoveryRequest(ctx, recoveryInput(fx, "request-auto"))
	if err != nil {
		t.Fatalf("second HandleRecoveryRequest() error = %v", err)
	}
	if second.Decision != recovery.DecisionManual {
		t.Fatalf("second result = %+v, want MANUAL", second)
	}
	saved := loadRecovery(t, fx.store, "request-auto")
	if saved.Decision != recovery.DecisionManual || saved.Status != recovery.RecordInProgress {
		t.Fatalf("saved recovery = %+v", saved)
	}
}

func TestReconcileInventoryAcknowledgesPendingAssignmentFromInventory(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)
	now := time.Now().UTC()
	pending, err := assignment.New(assignment.NewParams{
		ID: "assignment-pending", TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		NodeExecutionID: "node-exec-pending", NodeID: "b", TaskID: "task-pending", ExecutionID: "exec-pending",
		AgentID: "agent-1", AgentVersion: "1.0.0", WorkerID: "worker-1",
		WorkerInstanceID: fx.workerInstance, NeoTaskInstanceID: "neotask-1",
		Attempt: 2, FencingToken: 8, LeaseID: "lease-pending", DispatchedAt: now,
		AcceptDeadlineAt: now.Add(time.Minute), LeaseExpiresAt: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("assignment.New() error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Assignments().Create(ctx, pending)
	}); err != nil {
		t.Fatalf("create pending assignment error = %v", err)
	}
	result, err := fx.service.ReconcileInventory(ctx, InventoryInput{
		InventoryID: "inventory-1", WorkerInstanceID: fx.workerInstance,
		ReportedAt: now.Add(time.Second),
		Executions: []InventoryExecution{
			{
				TaskID: "task-1", ExecutionID: fx.executionID, AssignmentID: fx.assignmentID,
				FencingToken: fx.fencingToken, State: "RUNNING",
			},
			{
				TaskID: "task-pending", ExecutionID: "exec-pending", AssignmentID: "assignment-pending",
				FencingToken: 8, State: "RUNNING",
			},
		},
	})
	if err != nil {
		t.Fatalf("ReconcileInventory() error = %v", err)
	}
	if result.Acknowledged != 1 || result.Assignments != 2 || result.Missing != 0 ||
		result.Requeued != 0 || result.Failed != 0 {
		t.Fatalf("result = %+v", result)
	}
	var status assignment.Status
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		record, err := tx.Assignments().Get(ctx, "assignment-pending")
		if err != nil {
			return err
		}
		status = record.Status
		return nil
	}); err != nil {
		t.Fatalf("load pending assignment: %v", err)
	}
	if status != assignment.StatusAccepted {
		t.Fatalf("pending assignment status = %s, want ACCEPTED", status)
	}
}

func TestReconcileInventoryManualWhenCheckpointIncompatible(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedSafeWorker(t, fx, registry.StatusReady)
	now := time.Now().UTC()
	foreign, err := recovery.NewCheckpoint(recovery.NewCheckpointParams{
		ID: "checkpoint-foreign", ExecutionID: fx.executionID, AssignmentID: "other-assignment",
		NodeExecutionID: "node-exec-1", RunID: "run-1", TenantID: "tenant-1",
		WorkflowID: "workflow-1", FencingToken: fx.fencingToken, Sequence: 1, StateVersion: 2,
		Resource:  json.RawMessage(`{"resource_id":"resource-foreign","resource_type":"OTHER"}`),
		CreatedAt: now, ReceivedAt: now,
	})
	if err != nil {
		t.Fatalf("recovery.NewCheckpoint() error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Checkpoints().Create(ctx, foreign)
	}); err != nil {
		t.Fatalf("create checkpoint error = %v", err)
	}
	result, err := fx.service.ReconcileInventory(ctx, InventoryInput{
		InventoryID: "inventory-1", WorkerInstanceID: fx.workerInstance,
		ReportedAt: now,
		Executions: []InventoryExecution{{
			TaskID: "task-1", ExecutionID: fx.executionID, AssignmentID: fx.assignmentID,
			FencingToken: fx.fencingToken, State: "RUNNING", CheckpointID: "checkpoint-foreign",
		}},
	})
	if err != nil {
		t.Fatalf("ReconcileInventory() error = %v", err)
	}
	if result.Mismatched != 1 || result.Manual != 1 || result.Requeued != 0 {
		t.Fatalf("result = %+v", result)
	}
	saved := loadRecovery(t, fx.store, "inventory-"+fx.assignmentID)
	if saved.Decision != recovery.DecisionManual ||
		!strings.Contains(saved.Message, "incompatible checkpoint") {
		t.Fatalf("saved recovery = %+v", saved)
	}
}

func TestReconcileCheckpointsExpiresTerminalRunCheckpoints(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	if _, err := fx.service.HandleCheckpoint(ctx, checkpointInput(fx, "checkpoint-1", 1, 3)); err != nil {
		t.Fatalf("HandleCheckpoint() error = %v", err)
	}
	now := time.Now().UTC()
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		run, err := tx.Runs().Get(ctx, "tenant-1", "workflow-1", "run-1")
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
	summary, err := fx.service.ReconcileCheckpoints(ctx, 100)
	if err != nil {
		t.Fatalf("ReconcileCheckpoints() error = %v", err)
	}
	if summary.Expired != 1 || summary.Active != 0 {
		t.Fatalf("summary = %+v", summary)
	}
	expired := loadCheckpoint(t, fx.store, "checkpoint-1")
	if expired.Status != recovery.CheckpointExpired {
		t.Fatalf("checkpoint = %+v", expired)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		_, err := tx.Checkpoints().LatestByNodeExecution(ctx, "node-exec-1")
		return err
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("LatestByNodeExecution() error = %v, want ErrNotFound", err)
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

func TestResolveManualRequeueCompletesRecoveryAndIsIdempotent(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedManualRecovery(t, fx, "recovery-manual-1", "request-manual-1")
	dispatcher := &countingDispatcher{
		available: true,
		assigned: &assignment.Assignment{
			ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1",
		},
	}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{}, dispatcher)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}

	input := ResolveManualInput{
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		RecoveryID: "recovery-manual-1", Action: ManualActionRequeue,
		Message: "operator confirmed safe replay",
	}
	result, err := service.ResolveManual(ctx, input)
	if err != nil {
		t.Fatalf("ResolveManual() error = %v", err)
	}
	if !result.Applied || result.Recovery == nil ||
		result.Recovery.Status != recovery.RecordCompleted ||
		result.Recovery.NewAssignmentID != "assignment-2" ||
		result.Recovery.NewFencingToken != 8 ||
		result.Recovery.CompletedAt == nil || result.Recovery.Revision != 2 ||
		!strings.Contains(result.Recovery.Message, "operator confirmed safe replay") {
		t.Fatalf("result = %+v", result)
	}
	if dispatcher.dispatchCalls != 1 {
		t.Fatalf("dispatch calls = %d, want 1", dispatcher.dispatchCalls)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		old, err := tx.Assignments().Get(ctx, fx.assignmentID)
		if err != nil {
			return err
		}
		if old.Status != assignment.StatusRevoked {
			t.Errorf("old assignment status = %s, want REVOKED", old.Status)
		}
		node, err := tx.Nodes().Get(ctx, "node-exec-1")
		if err != nil {
			return err
		}
		if node.State != execution.NodeReady {
			t.Errorf("node state = %s, want READY", node.State)
		}
		return nil
	}); err != nil {
		t.Fatalf("inspect requeue state: %v", err)
	}

	duplicate, err := service.ResolveManual(ctx, input)
	if err != nil {
		t.Fatalf("duplicate ResolveManual() error = %v", err)
	}
	if duplicate.Applied || duplicate.Recovery.Revision != 2 {
		t.Fatalf("duplicate result = %+v", duplicate)
	}
	if dispatcher.dispatchCalls != 1 {
		t.Fatalf("dispatch calls after duplicate = %d, want 1", dispatcher.dispatchCalls)
	}

	conflict := input
	conflict.Action = ManualActionAbort
	if _, err := service.ResolveManual(ctx, conflict); !errors.Is(err, ErrRecoveryClosed) {
		t.Fatalf("conflict error = %v, want ErrRecoveryClosed", err)
	}
}

func TestResolveManualRequeueRollsBackWhenUnavailableOrExhausted(t *testing.T) {
	tests := []struct {
		name       string
		configure  func(t *testing.T, fx *recoveryFixture, dispatcher *countingDispatcher)
		dispatcher func() *countingDispatcher
		wantErr    error
	}{
		{
			name: "no dispatch candidate",
			dispatcher: func() *countingDispatcher {
				return &countingDispatcher{available: false}
			},
			wantErr: ErrRecoveryNoCandidate,
		},
		{
			name: "attempts exhausted",
			dispatcher: func() *countingDispatcher {
				return &countingDispatcher{available: true, assigned: &assignment.Assignment{
					ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1",
				}}
			},
			configure: func(t *testing.T, fx *recoveryFixture, _ *countingDispatcher) {
				t.Helper()
				if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
					node, err := tx.Nodes().Get(ctx, "node-exec-1")
					if err != nil {
						return err
					}
					expected := node.Revision
					node.Attempt = node.MaxAttempts
					node.Revision++
					return tx.Nodes().Update(ctx, node, expected)
				}); err != nil {
					t.Fatalf("exhaust attempts error = %v", err)
				}
			},
			wantErr: ErrRecoveryNotActionable,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			fx := newRecoveryFixture(t)
			seedManualRecovery(t, fx, "recovery-manual-1", "request-manual-1")
			dispatcher := testCase.dispatcher()
			if testCase.configure != nil {
				testCase.configure(t, fx, dispatcher)
			}
			service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{}, dispatcher)
			if err != nil {
				t.Fatalf("NewService() error = %v", err)
			}
			_, err = service.ResolveManual(context.Background(), ResolveManualInput{
				TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
				RecoveryID: "recovery-manual-1", Action: ManualActionRequeue,
			})
			if !errors.Is(err, testCase.wantErr) {
				t.Fatalf("error = %v, want %v", err, testCase.wantErr)
			}
			if dispatcher.dispatchCalls != 0 {
				t.Fatalf("dispatch calls = %d, want 0", dispatcher.dispatchCalls)
			}
			saved := loadRecoveryByID(t, fx.store, "recovery-manual-1")
			if saved.Status != recovery.RecordInProgress || saved.Revision != 1 {
				t.Fatalf("saved recovery = %+v", saved)
			}
			if err := fx.store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
				old, err := tx.Assignments().Get(ctx, fx.assignmentID)
				if err != nil {
					return err
				}
				if old.Status != assignment.StatusAccepted {
					t.Errorf("assignment status = %s, want ACCEPTED", old.Status)
				}
				node, err := tx.Nodes().Get(ctx, "node-exec-1")
				if err != nil {
					return err
				}
				if node.State != execution.NodeRunning {
					t.Errorf("node state = %s, want RUNNING", node.State)
				}
				return nil
			}); err != nil {
				t.Fatalf("inspect rolled back state: %v", err)
			}
		})
	}
}

func TestResolveManualRequeueRejectsIncompatibleCheckpoint(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedManualRecovery(t, fx, "recovery-manual-1", "request-manual-1")
	now := time.Now().UTC()
	foreign, err := recovery.NewCheckpoint(recovery.NewCheckpointParams{
		ID: "checkpoint-foreign", ExecutionID: fx.executionID, AssignmentID: fx.assignmentID,
		NodeExecutionID: "node-exec-1", RunID: "other-run", TenantID: "tenant-1",
		WorkflowID: "workflow-1", FencingToken: fx.fencingToken, Sequence: 1, StateVersion: 2,
		Resource:  json.RawMessage(`{"resource_id":"resource-foreign","resource_type":"OTHER"}`),
		CreatedAt: now, ReceivedAt: now,
	})
	if err != nil {
		t.Fatalf("recovery.NewCheckpoint() error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Checkpoints().Create(ctx, foreign)
	}); err != nil {
		t.Fatalf("create checkpoint error = %v", err)
	}
	dispatcher := &countingDispatcher{
		available: true,
		assigned: &assignment.Assignment{
			ID: "assignment-2", FencingToken: 8, NodeExecutionID: "node-exec-1",
		},
	}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{}, dispatcher)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	_, err = service.ResolveManual(ctx, ResolveManualInput{
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		RecoveryID: "recovery-manual-1", Action: ManualActionRequeue,
	})
	if !errors.Is(err, ErrRecoveryCheckpointIncompatible) {
		t.Fatalf("error = %v, want ErrRecoveryCheckpointIncompatible", err)
	}
	if dispatcher.dispatchCalls != 0 {
		t.Fatalf("dispatch calls = %d, want 0", dispatcher.dispatchCalls)
	}
}

func TestResolveManualAbortClosesRunRecoveriesAndIsIdempotent(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedManualRecovery(t, fx, "recovery-manual-1", "request-manual-1")
	seedManualRecovery(t, fx, "recovery-manual-2", "request-manual-2")
	aborter := &stubRunAborter{}
	service, err := NewService(fx.store, idgen.UUIDv7{}, clock.System{}, stubDispatcher{})
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	service = service.WithRunAborter(aborter)

	input := ResolveManualInput{
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		RecoveryID: "recovery-manual-1", Action: ManualActionAbort,
		Message: "operator aborted run",
	}
	result, err := service.ResolveManual(ctx, input)
	if err != nil {
		t.Fatalf("ResolveManual() error = %v", err)
	}
	if !result.Applied || result.Recovery.Status != recovery.RecordAborted ||
		result.Recovery.CompletedAt == nil || result.Recovery.Revision != 2 {
		t.Fatalf("result = %+v", result)
	}
	if aborter.calls != 1 || aborter.runID != "run-1" || aborter.reason != "operator aborted run" {
		t.Fatalf("aborter = %+v", aborter)
	}
	other := loadRecoveryByID(t, fx.store, "recovery-manual-2")
	if other.Status != recovery.RecordAborted || other.CompletedAt == nil ||
		!strings.Contains(other.Message, "run terminated by manual recovery recovery-manual-1") {
		t.Fatalf("other recovery = %+v", other)
	}

	duplicate, err := service.ResolveManual(ctx, input)
	if err != nil {
		t.Fatalf("duplicate ResolveManual() error = %v", err)
	}
	if duplicate.Applied || duplicate.Recovery.Revision != 2 {
		t.Fatalf("duplicate result = %+v", duplicate)
	}
	if aborter.calls != 1 {
		t.Fatalf("aborter calls = %d, want 1", aborter.calls)
	}
}

func TestResolveManualRejectsNonManualAndForeignScope(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	now := time.Now().UTC()
	automatic, err := recovery.NewRecord(recovery.NewRecordParams{
		ID: "recovery-auto-1", RequestID: "request-auto-1", DecisionID: "decision-auto-1",
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		ExecutionID: fx.executionID, NodeExecutionID: "node-exec-1", AssignmentID: fx.assignmentID,
		WorkerInstanceID: fx.workerInstance, Reason: "LEASE_EXPIRED", Message: "requeued",
		Decision: recovery.DecisionRequeue, Status: recovery.RecordCompleted,
		ReplaySafety: registry.ReplaySafe, PreviousFencingToken: fx.fencingToken,
		NewAssignmentID: "assignment-2", NewFencingToken: 8,
		CreatedAt: now, DecidedAt: &now, CompletedAt: &now,
	})
	if err != nil {
		t.Fatalf("recovery.NewRecord() error = %v", err)
	}
	if err := fx.store.WithinTx(ctx, func(ctx context.Context, tx ports.Store) error {
		return tx.Recoveries().Create(ctx, automatic)
	}); err != nil {
		t.Fatalf("seed automatic recovery error = %v", err)
	}
	if _, err := fx.service.ResolveManual(ctx, ResolveManualInput{
		TenantID: "tenant-1", WorkflowID: "workflow-1", RunID: "run-1",
		RecoveryID: "recovery-auto-1", Action: ManualActionAbort,
	}); !errors.Is(err, ErrRecoveryNotManual) {
		t.Fatalf("error = %v, want ErrRecoveryNotManual", err)
	}
	seedManualRecovery(t, fx, "recovery-manual-1", "request-manual-1")
	if _, err := fx.service.ResolveManual(ctx, ResolveManualInput{
		TenantID: "tenant-2", WorkflowID: "workflow-1", RunID: "run-1",
		RecoveryID: "recovery-manual-1", Action: ManualActionAbort,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("foreign scope error = %v, want ErrNotFound", err)
	}
}

func TestListAndGetRecoveriesScopedToRun(t *testing.T) {
	fx := newRecoveryFixture(t)
	ctx := context.Background()
	seedManualRecovery(t, fx, "recovery-manual-1", "request-manual-1")
	seedManualRecovery(t, fx, "recovery-manual-2", "request-manual-2")

	items, err := fx.service.ListRecoveries(ctx, "tenant-1", "workflow-1", "run-1")
	if err != nil {
		t.Fatalf("ListRecoveries() error = %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("recoveries = %d, want 2", len(items))
	}
	item, err := fx.service.GetRecovery(ctx, "tenant-1", "workflow-1", "run-1", "recovery-manual-2")
	if err != nil {
		t.Fatalf("GetRecovery() error = %v", err)
	}
	if item.ID != "recovery-manual-2" {
		t.Fatalf("recovery = %+v", item)
	}
	if _, err := fx.service.GetRecovery(ctx, "tenant-1", "workflow-1", "run-1", "missing"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing recovery error = %v, want ErrNotFound", err)
	}
	if _, err := fx.service.ListRecoveries(ctx, "tenant-2", "workflow-1", "run-1"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("foreign run error = %v, want ErrNotFound", err)
	}
}
