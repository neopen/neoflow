// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package memory 提供仅用于测试与本地开发的非持久化适配器。
package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

// Store 是仅用于测试与本地开发的非持久化适配器，不能作为生产权威存储。
// WithinTx 通过快照提交模拟事务语义，不支持嵌套调用。
type Store struct {
	mu    sync.RWMutex
	state *state
}

type state struct {
	workflows   map[string]*workflow.Workflow
	definitions map[string]ports.Definition
	outbox      []ports.OutboxMessage
	workers     map[string]*registry.WorkerInstance
	inbox       map[string]struct{}
	runs        map[string]*execution.Run
	nodes       map[string]*execution.NodeExecution
	assignments map[string]*assignment.Assignment
	controls    map[string]*control.Request
	checkpoints map[string]*recovery.Checkpoint
	recoveries  map[string]*recovery.Record
	renewals    map[string]*assignment.Renewal
	fencing     map[string]int64
	published   map[string]struct{}
}

// NewStore 创建空的内存存储。
func NewStore() *Store {
	return &Store{state: &state{
		workflows:   make(map[string]*workflow.Workflow),
		definitions: make(map[string]ports.Definition),
		workers:     make(map[string]*registry.WorkerInstance),
		inbox:       make(map[string]struct{}),
		runs:        make(map[string]*execution.Run),
		nodes:       make(map[string]*execution.NodeExecution),
		assignments: make(map[string]*assignment.Assignment),
		controls:    make(map[string]*control.Request),
		checkpoints: make(map[string]*recovery.Checkpoint),
		recoveries:  make(map[string]*recovery.Record),
		renewals:    make(map[string]*assignment.Renewal),
		fencing:     make(map[string]int64),
		published:   make(map[string]struct{}),
	}}
}

// WithinTx 在快照副本上执行回调，成功后才替换当前状态。
func (s *Store) WithinTx(ctx context.Context, fn func(ctx context.Context, store ports.Store) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	staged := &state{
		workflows:   cloneWorkflows(s.state.workflows),
		definitions: cloneDefinitions(s.state.definitions),
		outbox:      append([]ports.OutboxMessage(nil), s.state.outbox...),
		workers:     cloneWorkers(s.state.workers),
		inbox:       cloneInbox(s.state.inbox),
		runs:        cloneRuns(s.state.runs),
		nodes:       cloneNodes(s.state.nodes),
		assignments: cloneAssignments(s.state.assignments),
		controls:    cloneControls(s.state.controls),
		checkpoints: cloneCheckpoints(s.state.checkpoints),
		recoveries:  cloneRecoveries(s.state.recoveries),
		renewals:    cloneRenewals(s.state.renewals),
		fencing:     cloneCounters(s.state.fencing),
		published:   cloneInbox(s.state.published),
	}
	if err := fn(ctx, transaction{state: staged}); err != nil {
		return err
	}
	s.state = staged
	return nil
}

// OutboxMessages 返回已提交事件的副本，供测试与调试使用。
func (s *Store) OutboxMessages() []ports.OutboxMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()

	messages := make([]ports.OutboxMessage, len(s.state.outbox))
	for i, message := range s.state.outbox {
		message.Payload = append(json.RawMessage(nil), message.Payload...)
		messages[i] = message
	}
	return messages
}

type transaction struct {
	state *state
}

func (t transaction) Workflows() ports.WorkflowRepository     { return workflowRepository(t) }
func (t transaction) Definitions() ports.DefinitionRepository { return definitionRepository(t) }
func (t transaction) Outbox() ports.OutboxRepository          { return outboxRepository(t) }
func (t transaction) Workers() ports.WorkerRepository         { return workerRepository(t) }
func (t transaction) Inbox() ports.InboxRepository            { return inboxRepository(t) }
func (t transaction) Runs() ports.RunRepository               { return runRepository(t) }
func (t transaction) Nodes() ports.NodeExecutionRepository    { return nodeExecutionRepository(t) }
func (t transaction) Assignments() ports.AssignmentRepository { return assignmentRepository(t) }
func (t transaction) Controls() ports.ControlRepository       { return controlRepository(t) }
func (t transaction) Checkpoints() ports.CheckpointRepository { return checkpointRepository(t) }
func (t transaction) Recoveries() ports.RecoveryRepository    { return recoveryRepository(t) }
func (t transaction) Renewals() ports.LeaseRenewalRepository  { return leaseRenewalRepository(t) }
func (t transaction) FencingTokens() ports.FencingTokenRepository {
	return fencingTokenRepository(t)
}

type workflowRepository struct {
	state *state
}

func (r workflowRepository) Create(_ context.Context, item *workflow.Workflow) error {
	key := workflowKey(item.TenantID, item.ID)
	if _, exists := r.state.workflows[key]; exists {
		return fmt.Errorf("%w: %s", ports.ErrAlreadyExists, item.ID)
	}
	r.state.workflows[key] = item.Clone()
	return nil
}

func (r workflowRepository) Get(_ context.Context, tenantID, workflowID string) (*workflow.Workflow, error) {
	item, exists := r.state.workflows[workflowKey(tenantID, workflowID)]
	if !exists {
		return nil, fmt.Errorf("%w: %s", ports.ErrNotFound, workflowID)
	}
	return item.Clone(), nil
}

func (r workflowRepository) Update(_ context.Context, item *workflow.Workflow, expectedRevision uint64) error {
	key := workflowKey(item.TenantID, item.ID)
	existing, exists := r.state.workflows[key]
	if !exists {
		return fmt.Errorf("%w: %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	r.state.workflows[key] = item.Clone()
	return nil
}

type definitionRepository struct {
	state *state
}

func (r definitionRepository) Create(_ context.Context, item ports.Definition) error {
	key := definitionKey(item.WorkflowID, item.Version)
	if _, exists := r.state.definitions[key]; exists {
		return fmt.Errorf("%w: %s v%d", ports.ErrAlreadyExists, item.WorkflowID, item.Version)
	}
	r.state.definitions[key] = cloneDefinition(item)
	return nil
}

func (r definitionRepository) Get(_ context.Context, workflowID string, version uint64) (ports.Definition, error) {
	item, exists := r.state.definitions[definitionKey(workflowID, version)]
	if !exists {
		return ports.Definition{}, fmt.Errorf("%w: %s v%d", ports.ErrNotFound, workflowID, version)
	}
	return cloneDefinition(item), nil
}

type outboxRepository struct {
	state *state
}

func (r outboxRepository) Append(_ context.Context, message ports.OutboxMessage) error {
	message.Payload = append(json.RawMessage(nil), message.Payload...)
	r.state.outbox = append(r.state.outbox, message)
	return nil
}

func (r outboxRepository) ListDue(_ context.Context, now time.Time, limit int) ([]ports.OutboxMessage, error) {
	items := make([]ports.OutboxMessage, 0, limit)
	for _, message := range r.state.outbox {
		if _, published := r.state.published[message.ID]; published {
			continue
		}
		if message.DeadLetteredAt != nil {
			continue
		}
		if message.NextAttemptAt != nil && message.NextAttemptAt.After(now) {
			continue
		}
		message.Payload = append(json.RawMessage(nil), message.Payload...)
		items = append(items, message)
		if len(items) >= limit {
			break
		}
	}
	return items, nil
}

func (r outboxRepository) MarkPublished(_ context.Context, id string, _ time.Time) error {
	r.state.published[id] = struct{}{}
	return nil
}

func (r outboxRepository) MarkRetry(_ context.Context, id string, attempts int, nextAttemptAt time.Time, lastError string) error {
	for i := range r.state.outbox {
		if r.state.outbox[i].ID != id {
			continue
		}
		next := nextAttemptAt.UTC()
		r.state.outbox[i].Attempts = attempts
		r.state.outbox[i].NextAttemptAt = &next
		r.state.outbox[i].LastError = lastError
		return nil
	}
	return nil
}

func (r outboxRepository) MarkDeadLettered(_ context.Context, id string, attempts int, lastError string, at time.Time) error {
	for i := range r.state.outbox {
		if r.state.outbox[i].ID != id {
			continue
		}
		dead := at.UTC()
		r.state.outbox[i].Attempts = attempts
		r.state.outbox[i].LastError = lastError
		r.state.outbox[i].DeadLetteredAt = &dead
		return nil
	}
	return nil
}

func (r outboxRepository) ListDeadLettered(_ context.Context, limit int) ([]ports.OutboxMessage, error) {
	if limit <= 0 {
		return nil, nil
	}
	items := make([]ports.OutboxMessage, 0, limit)
	for _, message := range r.state.outbox {
		if _, published := r.state.published[message.ID]; published {
			continue
		}
		if message.DeadLetteredAt == nil {
			continue
		}
		message.Payload = append(json.RawMessage(nil), message.Payload...)
		items = append(items, message)
	}
	sort.SliceStable(items, func(i, j int) bool {
		if !items[i].DeadLetteredAt.Equal(*items[j].DeadLetteredAt) {
			return items[i].DeadLetteredAt.Before(*items[j].DeadLetteredAt)
		}
		return items[i].ID < items[j].ID
	})
	if len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r outboxRepository) RequeueDeadLettered(_ context.Context, ids []string, now time.Time) (int, error) {
	selected := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		selected[id] = struct{}{}
	}
	count := 0
	for i := range r.state.outbox {
		message := &r.state.outbox[i]
		if _, ok := selected[message.ID]; !ok || message.DeadLetteredAt == nil {
			continue
		}
		if _, published := r.state.published[message.ID]; published {
			continue
		}
		next := now.UTC()
		message.Attempts = 0
		message.NextAttemptAt = &next
		message.LastError = ""
		message.DeadLetteredAt = nil
		count++
	}
	return count, nil
}

type workerRepository struct {
	state *state
}

func (r workerRepository) Create(_ context.Context, item *registry.WorkerInstance) error {
	if _, exists := r.state.workers[item.WorkerInstanceID]; exists {
		return fmt.Errorf("%w: %s", ports.ErrAlreadyExists, item.WorkerInstanceID)
	}
	for _, existing := range r.state.workers {
		if existing.RegistrationID == item.RegistrationID {
			return fmt.Errorf("%w: registration %s", ports.ErrAlreadyExists, item.RegistrationID)
		}
	}
	r.state.workers[item.WorkerInstanceID] = item.Clone()
	return nil
}

func (r workerRepository) Get(_ context.Context, workerInstanceID string) (*registry.WorkerInstance, error) {
	item, exists := r.state.workers[workerInstanceID]
	if !exists {
		return nil, fmt.Errorf("%w: %s", ports.ErrNotFound, workerInstanceID)
	}
	return item.Clone(), nil
}

func (r workerRepository) GetByRegistration(_ context.Context, registrationID string) (*registry.WorkerInstance, error) {
	for _, item := range r.state.workers {
		if item.RegistrationID == registrationID {
			return item.Clone(), nil
		}
	}
	return nil, fmt.Errorf("%w: registration %s", ports.ErrNotFound, registrationID)
}

func (r workerRepository) ListActive(_ context.Context, now time.Time, limit int) ([]*registry.WorkerInstance, error) {
	items := make([]*registry.WorkerInstance, 0)
	for _, item := range r.state.workers {
		if item.Status != registry.StatusReady && item.Status != registry.StatusBusy {
			continue
		}
		if item.LastHeartbeatAt.IsZero() || !item.ExpiresAt.After(now) {
			continue
		}
		items = append(items, item.Clone())
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].LastHeartbeatAt.After(items[j].LastHeartbeatAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r workerRepository) ListExpiredActive(_ context.Context, now time.Time, limit int) ([]*registry.WorkerInstance, error) {
	items := make([]*registry.WorkerInstance, 0)
	for _, item := range r.state.workers {
		if item.Status != registry.StatusStarting && item.Status != registry.StatusReady &&
			item.Status != registry.StatusBusy && item.Status != registry.StatusDraining {
			continue
		}
		if item.ExpiresAt.IsZero() || item.ExpiresAt.After(now) {
			continue
		}
		items = append(items, item.Clone())
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].ExpiresAt.Equal(items[j].ExpiresAt) {
			return items[i].WorkerInstanceID < items[j].WorkerInstanceID
		}
		return items[i].ExpiresAt.Before(items[j].ExpiresAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r workerRepository) Update(_ context.Context, item *registry.WorkerInstance, expectedRevision uint64) error {
	existing, exists := r.state.workers[item.WorkerInstanceID]
	if !exists {
		return fmt.Errorf("%w: %s", ports.ErrNotFound, item.WorkerInstanceID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	for _, other := range r.state.workers {
		if other.WorkerInstanceID != item.WorkerInstanceID && other.RegistrationID == item.RegistrationID {
			return fmt.Errorf("%w: registration %s", ports.ErrAlreadyExists, item.RegistrationID)
		}
	}
	r.state.workers[item.WorkerInstanceID] = item.Clone()
	return nil
}

type inboxRepository struct {
	state *state
}

func (r inboxRepository) Seen(_ context.Context, messageID string) (bool, error) {
	_, seen := r.state.inbox[messageID]
	return seen, nil
}

func (r inboxRepository) MarkProcessed(_ context.Context, messageID string) error {
	r.state.inbox[messageID] = struct{}{}
	return nil
}

type runRepository struct {
	state *state
}

func (r runRepository) Create(_ context.Context, item *execution.Run) error {
	if _, exists := r.state.runs[item.ID]; exists {
		return fmt.Errorf("%w: run %s", ports.ErrAlreadyExists, item.ID)
	}
	if !item.State.Terminal() {
		for _, existing := range r.state.runs {
			if existing.WorkflowID == item.WorkflowID && !existing.State.Terminal() {
				return fmt.Errorf("%w: active run for workflow %s", ports.ErrAlreadyExists, item.WorkflowID)
			}
		}
	}
	r.state.runs[item.ID] = item.Clone()
	return nil
}

func (r runRepository) Get(_ context.Context, tenantID, workflowID, runID string) (*execution.Run, error) {
	item, exists := r.state.runs[runID]
	if !exists || item.TenantID != tenantID || item.WorkflowID != workflowID {
		return nil, fmt.Errorf("%w: run %s", ports.ErrNotFound, runID)
	}
	return item.Clone(), nil
}

func (r runRepository) GetByID(_ context.Context, runID string) (*execution.Run, error) {
	item, exists := r.state.runs[runID]
	if !exists {
		return nil, fmt.Errorf("%w: run %s", ports.ErrNotFound, runID)
	}
	return item.Clone(), nil
}

func (r runRepository) GetActive(_ context.Context, tenantID, workflowID string) (*execution.Run, error) {
	var active *execution.Run
	for _, item := range r.state.runs {
		if item.TenantID != tenantID || item.WorkflowID != workflowID || item.State.Terminal() {
			continue
		}
		if active == nil || item.CreatedAt.After(active.CreatedAt) {
			active = item
		}
	}
	if active == nil {
		return nil, fmt.Errorf("%w: active run for workflow %s", ports.ErrNotFound, workflowID)
	}
	return active.Clone(), nil
}

func (r runRepository) Update(_ context.Context, item *execution.Run, expectedRevision uint64) error {
	existing, exists := r.state.runs[item.ID]
	if !exists || existing.TenantID != item.TenantID || existing.WorkflowID != item.WorkflowID {
		return fmt.Errorf("%w: run %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	r.state.runs[item.ID] = item.Clone()
	return nil
}

func (r runRepository) List(_ context.Context, tenantID, workflowID string, limit int) ([]*execution.Run, error) {
	items := make([]*execution.Run, 0)
	for _, item := range r.state.runs {
		if item.TenantID == tenantID && item.WorkflowID == workflowID {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].CreatedAt.After(items[j].CreatedAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

type nodeExecutionRepository struct {
	state *state
}

func (r nodeExecutionRepository) CreateMany(_ context.Context, items []*execution.NodeExecution) error {
	for _, item := range items {
		if _, exists := r.state.nodes[item.ID]; exists {
			return fmt.Errorf("%w: node execution %s", ports.ErrAlreadyExists, item.ID)
		}
		for _, existing := range r.state.nodes {
			if existing.RunID == item.RunID && existing.NodeID == item.NodeID {
				return fmt.Errorf("%w: node execution %s/%s", ports.ErrAlreadyExists, item.RunID, item.NodeID)
			}
		}
	}
	for _, item := range items {
		r.state.nodes[item.ID] = item.Clone()
	}
	return nil
}

func (r nodeExecutionRepository) ListByRun(_ context.Context, runID string) ([]*execution.NodeExecution, error) {
	items := make([]*execution.NodeExecution, 0)
	for _, item := range r.state.nodes {
		if item.RunID == runID {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].NodeID < items[j].NodeID
		}
		return items[i].CreatedAt.Before(items[j].CreatedAt)
	})
	return items, nil
}

func (r nodeExecutionRepository) Get(_ context.Context, id string) (*execution.NodeExecution, error) {
	item, exists := r.state.nodes[id]
	if !exists {
		return nil, fmt.Errorf("%w: node execution %s", ports.ErrNotFound, id)
	}
	return item.Clone(), nil
}

func (r nodeExecutionRepository) ListReady(_ context.Context, now time.Time, limit int) ([]*execution.NodeExecution, error) {
	items := make([]*execution.NodeExecution, 0)
	for _, item := range r.state.nodes {
		if item.State == execution.NodeReady && !item.AvailableAt.After(now) {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Priority != items[j].Priority {
			return items[i].Priority < items[j].Priority
		}
		if !items[i].AvailableAt.Equal(items[j].AvailableAt) {
			return items[i].AvailableAt.Before(items[j].AvailableAt)
		}
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].CreatedAt.Before(items[j].CreatedAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r nodeExecutionRepository) ListTimedOut(_ context.Context, now time.Time, defaultTimeout time.Duration, limit int) ([]*execution.NodeExecution, error) {
	items := make([]*execution.NodeExecution, 0)
	for _, item := range r.state.nodes {
		if item.State != execution.NodeRunning || item.StartedAt == nil {
			continue
		}
		run, exists := r.state.runs[item.RunID]
		if !exists || run.State != execution.RunRunning {
			continue
		}
		timeout := item.Timeout
		if timeout <= 0 {
			timeout = defaultTimeout
		}
		if item.StartedAt.Add(timeout).After(now) {
			continue
		}
		items = append(items, item.Clone())
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].StartedAt.Equal(*items[j].StartedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].StartedAt.Before(*items[j].StartedAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r nodeExecutionRepository) Update(_ context.Context, item *execution.NodeExecution, expectedRevision uint64) error {
	existing, exists := r.state.nodes[item.ID]
	if !exists || existing.RunID != item.RunID {
		return fmt.Errorf("%w: node execution %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	r.state.nodes[item.ID] = item.Clone()
	return nil
}

type assignmentRepository struct {
	state *state
}

func (r assignmentRepository) Create(_ context.Context, item *assignment.Assignment) error {
	if _, exists := r.state.assignments[item.ID]; exists {
		return fmt.Errorf("%w: assignment %s", ports.ErrAlreadyExists, item.ID)
	}
	if item.Active() {
		for _, existing := range r.state.assignments {
			if existing.NodeExecutionID == item.NodeExecutionID && existing.Active() {
				return fmt.Errorf("%w: active assignment for node execution %s", ports.ErrAlreadyExists, item.NodeExecutionID)
			}
		}
	}
	r.state.assignments[item.ID] = item.Clone()
	return nil
}

func (r assignmentRepository) Get(_ context.Context, assignmentID string) (*assignment.Assignment, error) {
	item, exists := r.state.assignments[assignmentID]
	if !exists {
		return nil, fmt.Errorf("%w: assignment %s", ports.ErrNotFound, assignmentID)
	}
	return item.Clone(), nil
}

func (r assignmentRepository) GetByExecutionID(_ context.Context, executionID string) (*assignment.Assignment, error) {
	for _, item := range r.state.assignments {
		if item.ExecutionID == executionID {
			return item.Clone(), nil
		}
	}
	return nil, fmt.Errorf("%w: assignment for execution %s", ports.ErrNotFound, executionID)
}

func (r assignmentRepository) GetActiveByNodeExecution(_ context.Context, nodeExecutionID string) (*assignment.Assignment, error) {
	for _, item := range r.state.assignments {
		if item.NodeExecutionID == nodeExecutionID && item.Active() {
			return item.Clone(), nil
		}
	}
	return nil, fmt.Errorf("%w: active assignment for node execution %s", ports.ErrNotFound, nodeExecutionID)
}

func (r assignmentRepository) ListActiveByRun(_ context.Context, runID string) ([]*assignment.Assignment, error) {
	items := make([]*assignment.Assignment, 0)
	for _, item := range r.state.assignments {
		if item.RunID == runID && item.Active() {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].CreatedAt.Before(items[j].CreatedAt)
	})
	return items, nil
}

func (r assignmentRepository) ListPendingExpired(_ context.Context, now time.Time, limit int) ([]*assignment.Assignment, error) {
	items := make([]*assignment.Assignment, 0)
	for _, item := range r.state.assignments {
		if item.Status != assignment.StatusPending {
			continue
		}
		if item.AcceptDeadlineAt.IsZero() || item.AcceptDeadlineAt.After(now) {
			continue
		}
		items = append(items, item.Clone())
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].AcceptDeadlineAt.Equal(items[j].AcceptDeadlineAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].AcceptDeadlineAt.Before(items[j].AcceptDeadlineAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r assignmentRepository) ListAcceptedLeaseExpired(_ context.Context, now time.Time, limit int) ([]*assignment.Assignment, error) {
	items := make([]*assignment.Assignment, 0)
	for _, item := range r.state.assignments {
		if item.Status != assignment.StatusAccepted || item.Lease.Status != assignment.LeaseActive {
			continue
		}
		if item.Lease.ExpiresAt.IsZero() || item.Lease.ExpiresAt.After(now) {
			continue
		}
		items = append(items, item.Clone())
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Lease.ExpiresAt.Equal(items[j].Lease.ExpiresAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].Lease.ExpiresAt.Before(items[j].Lease.ExpiresAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r assignmentRepository) ListAcceptedByWorkerInstance(_ context.Context, workerInstanceID string) ([]*assignment.Assignment, error) {
	items := make([]*assignment.Assignment, 0)
	for _, item := range r.state.assignments {
		if item.WorkerInstanceID == workerInstanceID && item.Status == assignment.StatusAccepted {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].CreatedAt.Before(items[j].CreatedAt)
	})
	return items, nil
}

func (r assignmentRepository) ListPendingByWorkerInstance(_ context.Context, workerInstanceID string) ([]*assignment.Assignment, error) {
	items := make([]*assignment.Assignment, 0)
	for _, item := range r.state.assignments {
		if item.WorkerInstanceID == workerInstanceID && item.Status == assignment.StatusPending {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].CreatedAt.Before(items[j].CreatedAt)
	})
	return items, nil
}

func (r assignmentRepository) CountActiveByWorker(_ context.Context, workerInstanceID string) (int, error) {
	count := 0
	for _, item := range r.state.assignments {
		if item.WorkerInstanceID == workerInstanceID && item.Active() {
			count++
		}
	}
	return count, nil
}

func (r assignmentRepository) Update(_ context.Context, item *assignment.Assignment, expectedRevision uint64) error {
	existing, exists := r.state.assignments[item.ID]
	if !exists {
		return fmt.Errorf("%w: assignment %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	r.state.assignments[item.ID] = item.Clone()
	return nil
}

type fencingTokenRepository struct {
	state *state
}

func (r fencingTokenRepository) Next(_ context.Context, scopeID string) (int64, error) {
	r.state.fencing[scopeID]++
	return r.state.fencing[scopeID], nil
}

type controlRepository struct {
	state *state
}

func (r controlRepository) Create(_ context.Context, item *control.Request) error {
	if _, exists := r.state.controls[item.ID]; exists {
		return fmt.Errorf("%w: control %s", ports.ErrAlreadyExists, item.ID)
	}
	r.state.controls[item.ID] = item.Clone()
	return nil
}

func (r controlRepository) Get(_ context.Context, controlID string) (*control.Request, error) {
	item, exists := r.state.controls[controlID]
	if !exists {
		return nil, fmt.Errorf("%w: control %s", ports.ErrNotFound, controlID)
	}
	return item.Clone(), nil
}

func (r controlRepository) ListByRun(_ context.Context, runID string) ([]*control.Request, error) {
	items := make([]*control.Request, 0, 8)
	for _, item := range r.state.controls {
		if item.RunID == runID {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].RequestedAt.Equal(items[j].RequestedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].RequestedAt.Before(items[j].RequestedAt)
	})
	return items, nil
}

func (r controlRepository) ListOverdue(_ context.Context, now time.Time, limit int) ([]*control.Request, error) {
	items := make([]*control.Request, 0, 8)
	for _, item := range r.state.controls {
		if item.Status != control.StatusPending && item.Status != control.StatusAccepted {
			continue
		}
		if item.ApplyDeadlineAt == nil || item.ApplyDeadlineAt.After(now) {
			continue
		}
		items = append(items, item.Clone())
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].ApplyDeadlineAt.Equal(*items[j].ApplyDeadlineAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].ApplyDeadlineAt.Before(*items[j].ApplyDeadlineAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r controlRepository) Update(_ context.Context, item *control.Request, expectedRevision uint64) error {
	existing, exists := r.state.controls[item.ID]
	if !exists {
		return fmt.Errorf("%w: control %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	r.state.controls[item.ID] = item.Clone()
	return nil
}

type checkpointRepository struct {
	state *state
}

func (r checkpointRepository) Create(_ context.Context, item *recovery.Checkpoint) error {
	if _, exists := r.state.checkpoints[item.ID]; exists {
		return fmt.Errorf("%w: checkpoint %s", ports.ErrAlreadyExists, item.ID)
	}
	for _, existing := range r.state.checkpoints {
		if existing.ExecutionID == item.ExecutionID && existing.Sequence == item.Sequence {
			return fmt.Errorf("%w: checkpoint sequence %s/%d", ports.ErrAlreadyExists, item.ExecutionID, item.Sequence)
		}
	}
	r.state.checkpoints[item.ID] = item.Clone()
	return nil
}

func (r checkpointRepository) Get(_ context.Context, checkpointID string) (*recovery.Checkpoint, error) {
	item, exists := r.state.checkpoints[checkpointID]
	if !exists {
		return nil, fmt.Errorf("%w: checkpoint %s", ports.ErrNotFound, checkpointID)
	}
	return item.Clone(), nil
}

func (r checkpointRepository) LatestByNodeExecution(_ context.Context, nodeExecutionID string) (*recovery.Checkpoint, error) {
	var latest *recovery.Checkpoint
	for _, item := range r.state.checkpoints {
		if item.NodeExecutionID != nodeExecutionID || item.Status != recovery.CheckpointActive {
			continue
		}
		if latest == nil || item.ReceivedAt.After(latest.ReceivedAt) ||
			(item.ReceivedAt.Equal(latest.ReceivedAt) && item.Sequence > latest.Sequence) {
			latest = item
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("%w: checkpoint for node execution %s", ports.ErrNotFound, nodeExecutionID)
	}
	return latest.Clone(), nil
}

func (r checkpointRepository) LatestByExecution(_ context.Context, executionID string) (*recovery.Checkpoint, error) {
	var latest *recovery.Checkpoint
	for _, item := range r.state.checkpoints {
		if item.ExecutionID != executionID || item.Status != recovery.CheckpointActive {
			continue
		}
		if latest == nil || item.Sequence > latest.Sequence {
			latest = item
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("%w: checkpoint for execution %s", ports.ErrNotFound, executionID)
	}
	return latest.Clone(), nil
}

func (r checkpointRepository) ListActive(_ context.Context, limit int) ([]*recovery.Checkpoint, error) {
	items := make([]*recovery.Checkpoint, 0)
	for _, item := range r.state.checkpoints {
		if item.Status == recovery.CheckpointActive {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].ReceivedAt.Equal(items[j].ReceivedAt) {
			return items[i].Sequence > items[j].Sequence
		}
		return items[i].ReceivedAt.Before(items[j].ReceivedAt)
	})
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

func (r checkpointRepository) SupersedeActiveByNodeExecution(_ context.Context, nodeExecutionID, supersededBy string, now time.Time) error {
	for _, item := range r.state.checkpoints {
		if item.NodeExecutionID != nodeExecutionID || item.Status != recovery.CheckpointActive {
			continue
		}
		updated := item.Clone()
		if err := updated.Supersede(supersededBy, now); err != nil {
			return err
		}
		r.state.checkpoints[item.ID] = updated
	}
	return nil
}

func (r checkpointRepository) Expire(_ context.Context, checkpointID string, now time.Time) error {
	item, exists := r.state.checkpoints[checkpointID]
	if !exists {
		return fmt.Errorf("%w: checkpoint %s", ports.ErrNotFound, checkpointID)
	}
	if item.Status != recovery.CheckpointActive {
		return nil
	}
	updated := item.Clone()
	if err := updated.Expire(now); err != nil {
		return err
	}
	r.state.checkpoints[checkpointID] = updated
	return nil
}

type recoveryRepository struct {
	state *state
}

func (r recoveryRepository) Create(_ context.Context, item *recovery.Record) error {
	if _, exists := r.state.recoveries[item.ID]; exists {
		return fmt.Errorf("%w: recovery record %s", ports.ErrAlreadyExists, item.ID)
	}
	for _, existing := range r.state.recoveries {
		if existing.RequestID == item.RequestID {
			return fmt.Errorf("%w: recovery request %s", ports.ErrAlreadyExists, item.RequestID)
		}
	}
	r.state.recoveries[item.ID] = item.Clone()
	return nil
}

func (r recoveryRepository) Get(_ context.Context, recoveryID string) (*recovery.Record, error) {
	item, exists := r.state.recoveries[recoveryID]
	if !exists {
		return nil, fmt.Errorf("%w: recovery record %s", ports.ErrNotFound, recoveryID)
	}
	return item.Clone(), nil
}

func (r recoveryRepository) GetByRequestID(_ context.Context, requestID string) (*recovery.Record, error) {
	for _, item := range r.state.recoveries {
		if item.RequestID == requestID {
			return item.Clone(), nil
		}
	}
	return nil, fmt.Errorf("%w: recovery request %s", ports.ErrNotFound, requestID)
}

func (r recoveryRepository) ListByRun(_ context.Context, runID string) ([]*recovery.Record, error) {
	items := make([]*recovery.Record, 0)
	for _, item := range r.state.recoveries {
		if item.RunID == runID {
			items = append(items, item.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].ID < items[j].ID
		}
		return items[i].CreatedAt.Before(items[j].CreatedAt)
	})
	return items, nil
}

func (r recoveryRepository) HasOpenManualByNodeExecution(_ context.Context, nodeExecutionID string) (bool, error) {
	for _, item := range r.state.recoveries {
		if item.NodeExecutionID == nodeExecutionID && item.Decision == recovery.DecisionManual &&
			item.Status == recovery.RecordInProgress {
			return true, nil
		}
	}
	return false, nil
}

func (r recoveryRepository) Update(_ context.Context, item *recovery.Record, expectedRevision uint64) error {
	existing, exists := r.state.recoveries[item.ID]
	if !exists {
		return fmt.Errorf("%w: recovery record %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: recovery record %s expected revision %d, current %d",
			ports.ErrRevisionConflict, item.ID, expectedRevision, existing.Revision)
	}
	r.state.recoveries[item.ID] = item.Clone()
	return nil
}

type leaseRenewalRepository struct {
	state *state
}

func (r leaseRenewalRepository) Create(_ context.Context, item *assignment.Renewal) error {
	if _, exists := r.state.renewals[item.RenewalID]; exists {
		return fmt.Errorf("%w: renewal %s", ports.ErrAlreadyExists, item.RenewalID)
	}
	r.state.renewals[item.RenewalID] = item.Clone()
	return nil
}

func (r leaseRenewalRepository) Get(_ context.Context, renewalID string) (*assignment.Renewal, error) {
	item, exists := r.state.renewals[renewalID]
	if !exists {
		return nil, fmt.Errorf("%w: renewal %s", ports.ErrNotFound, renewalID)
	}
	return item.Clone(), nil
}

func workflowKey(tenantID, workflowID string) string {
	return tenantID + "\x00" + workflowID
}

func definitionKey(workflowID string, version uint64) string {
	return workflowID + "\x00" + strconv.FormatUint(version, 10)
}

func cloneDefinition(item ports.Definition) ports.Definition {
	item.Nodes = append([]dag.Node(nil), item.Nodes...)
	item.Edges = append([]dag.Edge(nil), item.Edges...)
	return item
}

func cloneDefinitions(source map[string]ports.Definition) map[string]ports.Definition {
	cloned := make(map[string]ports.Definition, len(source))
	for key, item := range source {
		cloned[key] = cloneDefinition(item)
	}
	return cloned
}

func cloneWorkflows(source map[string]*workflow.Workflow) map[string]*workflow.Workflow {
	cloned := make(map[string]*workflow.Workflow, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneWorkers(source map[string]*registry.WorkerInstance) map[string]*registry.WorkerInstance {
	cloned := make(map[string]*registry.WorkerInstance, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneInbox(source map[string]struct{}) map[string]struct{} {
	cloned := make(map[string]struct{}, len(source))
	for key := range source {
		cloned[key] = struct{}{}
	}
	return cloned
}

func cloneRuns(source map[string]*execution.Run) map[string]*execution.Run {
	cloned := make(map[string]*execution.Run, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneNodes(source map[string]*execution.NodeExecution) map[string]*execution.NodeExecution {
	cloned := make(map[string]*execution.NodeExecution, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneAssignments(source map[string]*assignment.Assignment) map[string]*assignment.Assignment {
	cloned := make(map[string]*assignment.Assignment, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneControls(source map[string]*control.Request) map[string]*control.Request {
	cloned := make(map[string]*control.Request, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneCounters(source map[string]int64) map[string]int64 {
	cloned := make(map[string]int64, len(source))
	for key, value := range source {
		cloned[key] = value
	}
	return cloned
}

func cloneCheckpoints(source map[string]*recovery.Checkpoint) map[string]*recovery.Checkpoint {
	cloned := make(map[string]*recovery.Checkpoint, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneRecoveries(source map[string]*recovery.Record) map[string]*recovery.Record {
	cloned := make(map[string]*recovery.Record, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}

func cloneRenewals(source map[string]*assignment.Renewal) map[string]*assignment.Renewal {
	cloned := make(map[string]*assignment.Renewal, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}
