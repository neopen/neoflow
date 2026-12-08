// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package schedulerapp 负责就绪节点匹配与执行授权派发。
package schedulerapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/protocol"
)

const (
	defaultBatchSize      = 50
	defaultMaxPerWorker   = 1
	defaultLeaseTTL       = 5 * time.Minute
	defaultAcceptTimeout  = 1 * time.Minute
	defaultTaskTimeout    = 10 * time.Minute
	defaultWorkerCacheTTL = 5 * time.Second
	activeWorkerListLimit = 100
	assignmentSubjectType = "assignment"
)

// Options 控制调度批量、租约与 Worker 快照缓存时间。
type Options struct {
	BatchSize              int
	MaxExecutionsPerWorker int
	LeaseTTL               time.Duration
	AcceptTimeout          time.Duration
	TaskTimeout            time.Duration
	WorkerCacheTTL         time.Duration
}

// DefaultOptions 返回单控制面 MVP 的默认调度参数。
func DefaultOptions() Options {
	return Options{
		BatchSize:              defaultBatchSize,
		MaxExecutionsPerWorker: defaultMaxPerWorker,
		LeaseTTL:               defaultLeaseTTL,
		AcceptTimeout:          defaultAcceptTimeout,
		TaskTimeout:            defaultTaskTimeout,
		WorkerCacheTTL:         defaultWorkerCacheTTL,
	}
}

// Service 扫描 READY 节点并为匹配的 Worker 创建授权。
type Service struct {
	tx              ports.Transactor
	ids             ports.IDGenerator
	clock           ports.Clock
	contractVersion string
	options         Options
	logger          *slog.Logger

	cacheMu     sync.Mutex
	cachedNodes []*registry.WorkerInstance
	cacheExpiry time.Time

	admissionMu     sync.Mutex
	admissionLogged map[string]time.Time
}

func (s *Service) activeWorkers(ctx context.Context, store ports.Store, now time.Time) ([]*registry.WorkerInstance, error) {
	s.cacheMu.Lock()
	if now.Before(s.cacheExpiry) {
		cached := make([]*registry.WorkerInstance, len(s.cachedNodes))
		for i, worker := range s.cachedNodes {
			cached[i] = worker.Clone()
		}
		s.cacheMu.Unlock()
		return cached, nil
	}
	s.cacheMu.Unlock()

	workers, err := store.Workers().ListActive(ctx, now, activeWorkerListLimit)
	if err != nil {
		return nil, err
	}
	s.cacheMu.Lock()
	s.cachedNodes = workers
	s.cacheExpiry = now.Add(s.options.WorkerCacheTTL)
	s.cacheMu.Unlock()
	return workers, nil
}

// NewService 构造调度服务；契约版本用于派发消息。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock, contractVersion string, options Options) (*Service, error) {
	if tx == nil || ids == nil || clock == nil {
		return nil, errors.New("scheduler service: dependencies must not be nil")
	}
	if contractVersion == "" {
		return nil, errors.New("scheduler service: contract version must not be empty")
	}
	if options.BatchSize <= 0 || options.MaxExecutionsPerWorker <= 0 ||
		options.LeaseTTL <= 0 || options.AcceptTimeout <= 0 || options.TaskTimeout <= 0 ||
		options.WorkerCacheTTL <= 0 {
		return nil, errors.New("scheduler service: options must be positive")
	}
	if options.AcceptTimeout >= options.LeaseTTL {
		return nil, errors.New("scheduler service: accept timeout must be shorter than lease TTL")
	}
	return &Service{
		tx:              tx,
		ids:             ids,
		clock:           clock,
		contractVersion: contractVersion,
		options:         options,
		logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		admissionLogged: make(map[string]time.Time),
	}, nil
}

// WithLogger 注入结构化日志器；未注入时丢弃日志。
func (s *Service) WithLogger(logger *slog.Logger) *Service {
	if logger != nil {
		s.logger = logger
	}
	return s
}

// DispatchOnce 扫描一批 READY 节点并尝试派发，返回成功派发数量。
func (s *Service) DispatchOnce(ctx context.Context) (int, error) {
	now := s.clock.Now().UTC()
	var (
		nodes   []*execution.NodeExecution
		workers []*registry.WorkerInstance
		counts  map[string]int
		runs    map[string]*execution.Run
	)
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		ready, err := store.Nodes().ListReady(ctx, now, s.options.BatchSize)
		if err != nil {
			return err
		}
		nodes = ready
		if len(nodes) == 0 {
			return nil
		}
		active, err := s.activeWorkers(ctx, store, now)
		if err != nil {
			return err
		}
		workers = active
		counts = make(map[string]int, len(workers))
		for _, worker := range workers {
			count, err := store.Assignments().CountActiveByWorker(ctx, worker.WorkerInstanceID)
			if err != nil {
				return err
			}
			counts[worker.WorkerInstanceID] = count
		}
		runs = make(map[string]*execution.Run, len(nodes))
		for _, node := range nodes {
			if _, ok := runs[node.RunID]; ok {
				continue
			}
			run, err := store.Runs().GetByID(ctx, node.RunID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					continue
				}
				return err
			}
			runs[node.RunID] = run
		}
		return nil
	}); err != nil {
		return 0, fmt.Errorf("scan ready nodes: %w", err)
	}

	assigned := 0
	for _, node := range nodes {
		run, ok := runs[node.RunID]
		if !ok || run.State != execution.RunRunning {
			continue
		}
		candidate := selectWorker(workers, counts, node, s.options.MaxExecutionsPerWorker)
		if candidate == nil {
			if node.SandboxPolicy != nil {
				s.logSandboxAdmissionDenied(node, run, now)
			}
			continue
		}
		created, err := s.dispatch(ctx, node, candidate, now)
		if err != nil {
			return assigned, err
		}
		if created {
			assigned++
			counts[candidate.instance.WorkerInstanceID]++
		}
	}
	return assigned, nil
}

type candidate struct {
	instance     *registry.WorkerInstance
	agentID      string
	agentVersion string
}

func (s *Service) dispatch(ctx context.Context, ready *execution.NodeExecution, target *candidate, now time.Time) (bool, error) {
	var created bool
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		var dispatchErr error
		_, created, dispatchErr = s.dispatchInStore(ctx, store, ready, target, now)
		return dispatchErr
	})
	if err != nil {
		return false, fmt.Errorf("dispatch node %s: %w", ready.NodeID, err)
	}
	return created, nil
}

// HasDispatchCandidate 判断指定节点当前是否存在可用 Worker，不改变节点状态。
// 节点可以仍处于 RUNNING，供恢复重排预检使用；excludeAssignmentID 用于扣除将被撤销的旧授权。
func (s *Service) HasDispatchCandidate(ctx context.Context, store ports.Store, nodeExecutionID, excludeAssignmentID string) (bool, error) {
	now := s.clock.Now().UTC()
	node, err := store.Nodes().Get(ctx, nodeExecutionID)
	if err != nil {
		return false, err
	}
	if node.State.Terminal() {
		return false, nil
	}
	run, err := store.Runs().GetByID(ctx, node.RunID)
	if err != nil {
		return false, err
	}
	if run.State != execution.RunRunning {
		return false, nil
	}
	target, err := s.selectDispatchTarget(ctx, store, node, now, excludeAssignmentID)
	if err != nil {
		return false, err
	}
	return target != nil, nil
}

// DispatchNodeInStore 在调用方事务内为指定 READY 节点派发授权。
func (s *Service) DispatchNodeInStore(ctx context.Context, store ports.Store, nodeExecutionID string) (*assignment.Assignment, bool, error) {
	now := s.clock.Now().UTC()
	node, err := store.Nodes().Get(ctx, nodeExecutionID)
	if err != nil {
		return nil, false, err
	}
	if node.State != execution.NodeReady {
		return nil, false, nil
	}
	run, err := store.Runs().GetByID(ctx, node.RunID)
	if err != nil {
		return nil, false, err
	}
	if run.State != execution.RunRunning {
		return nil, false, nil
	}
	target, err := s.selectDispatchTarget(ctx, store, node, now, "")
	if err != nil {
		return nil, false, err
	}
	if target == nil {
		return nil, false, nil
	}
	return s.dispatchInStore(ctx, store, node, target, now)
}

func (s *Service) selectDispatchTarget(ctx context.Context, store ports.Store, node *execution.NodeExecution, now time.Time, excludeAssignmentID string) (*candidate, error) {
	workers, err := s.activeWorkers(ctx, store, now)
	if err != nil {
		return nil, err
	}
	excludeWorker := ""
	if excludeAssignmentID != "" {
		record, err := store.Assignments().Get(ctx, excludeAssignmentID)
		if err != nil && !errors.Is(err, ports.ErrNotFound) {
			return nil, err
		}
		if record != nil && record.Active() {
			excludeWorker = record.WorkerInstanceID
		}
	}
	counts := make(map[string]int, len(workers))
	for _, worker := range workers {
		count, err := store.Assignments().CountActiveByWorker(ctx, worker.WorkerInstanceID)
		if err != nil {
			return nil, err
		}
		if worker.WorkerInstanceID == excludeWorker && count > 0 {
			count--
		}
		counts[worker.WorkerInstanceID] = count
	}
	return selectWorker(workers, counts, node, s.options.MaxExecutionsPerWorker), nil
}

func (s *Service) dispatchInStore(ctx context.Context, store ports.Store, ready *execution.NodeExecution, target *candidate, now time.Time) (*assignment.Assignment, bool, error) {
	node, err := store.Nodes().Get(ctx, ready.ID)
	if err != nil {
		return nil, false, err
	}
	if node.State != execution.NodeReady {
		return nil, false, nil
	}
	currentRun, err := store.Runs().GetByID(ctx, node.RunID)
	if err != nil {
		return nil, false, err
	}
	if currentRun.State != execution.RunRunning {
		return nil, false, nil
	}
	worker, err := store.Workers().Get(ctx, target.instance.WorkerInstanceID)
	if err != nil {
		return nil, false, err
	}
	if worker.Status != registry.StatusReady && worker.Status != registry.StatusBusy {
		return nil, false, nil
	}
	if worker.LastHeartbeatAt.IsZero() || !worker.ExpiresAt.After(now) {
		return nil, false, nil
	}

	expectedRevision := node.Revision
	if err := node.TransitionTo(execution.NodeRunning, now); err != nil {
		return nil, false, err
	}
	node.Attempt++
	fencingToken, err := store.FencingTokens().Next(ctx, node.ID)
	if err != nil {
		return nil, false, err
	}
	node.FencingToken = fencingToken
	if err := store.Nodes().Update(ctx, node, expectedRevision); err != nil {
		if errors.Is(err, ports.ErrRevisionConflict) {
			return nil, false, nil
		}
		return nil, false, err
	}

	assignmentID, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("generate assignment id: %w", err)
	}
	taskID, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("generate task id: %w", err)
	}
	executionID, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("generate execution id: %w", err)
	}
	leaseID, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("generate lease id: %w", err)
	}

	record, err := assignment.New(assignment.NewParams{
		ID:                assignmentID,
		TenantID:          currentRun.TenantID,
		WorkflowID:        currentRun.WorkflowID,
		RunID:             currentRun.ID,
		NodeExecutionID:   node.ID,
		NodeID:            node.NodeID,
		TaskID:            taskID,
		ExecutionID:       executionID,
		AgentID:           target.agentID,
		AgentVersion:      target.agentVersion,
		ExecutionTrust:    node.ExecutionTrust,
		SandboxPolicy:     node.SandboxPolicy,
		WorkerID:          worker.WorkerID,
		WorkerInstanceID:  worker.WorkerInstanceID,
		NeoTaskInstanceID: worker.NeoTaskInstanceID,
		Attempt:           node.Attempt,
		FencingToken:      node.FencingToken,
		LeaseID:           leaseID,
		DispatchedAt:      now,
		AcceptDeadlineAt:  now.Add(s.options.AcceptTimeout),
		LeaseExpiresAt:    now.Add(s.options.LeaseTTL),
	})
	if err != nil {
		return nil, false, err
	}
	if err := store.Assignments().Create(ctx, record); err != nil {
		return nil, false, err
	}

	taskTimeout := s.options.TaskTimeout
	if node.Timeout > 0 {
		taskTimeout = node.Timeout
	}
	checkpoint, err := store.Checkpoints().LatestByNodeExecution(ctx, node.ID)
	if err != nil && !errors.Is(err, ports.ErrNotFound) {
		return nil, false, err
	}
	payload, err := buildDispatch(record, node, currentRun, checkpoint, s.contractVersion, taskTimeout, now)
	if err != nil {
		return nil, false, err
	}
	eventID, err := s.ids.New()
	if err != nil {
		return nil, false, fmt.Errorf("generate outbox id: %w", err)
	}
	if err := store.Outbox().Append(ctx, ports.OutboxMessage{
		ID:          eventID,
		Type:        protocol.TypeExecutionAssign,
		Topic:       protocol.TopicExecutionAssignPrefix + worker.WorkerInstanceID,
		SubjectType: assignmentSubjectType,
		SubjectID:   record.ID,
		OccurredAt:  now,
		Payload:     payload,
	}); err != nil {
		return nil, false, err
	}
	return record, true, nil
}

func selectWorker(workers []*registry.WorkerInstance, counts map[string]int, node *execution.NodeExecution, maxPerWorker int) *candidate {
	var best *candidate
	bestCount := 0
	for _, worker := range workers {
		count := counts[worker.WorkerInstanceID]
		if reported := worker.ActiveExecutionCount + worker.QueuedExecutionCount; reported > count {
			count = reported
		}
		if count >= maxPerWorker {
			continue
		}
		if node.SandboxPolicy != nil && !supportsSandbox(worker, node.SandboxPolicy) {
			continue
		}
		agentID, agentVersion, ok := matchAdvertisement(worker.Advertisements, node.TaskType, node.Agent)
		if !ok {
			continue
		}
		if best == nil || count < bestCount ||
			(count == bestCount && worker.Status == registry.StatusReady && best.instance.Status == registry.StatusBusy) ||
			(count == bestCount && worker.Status == best.instance.Status && worker.WorkerInstanceID < best.instance.WorkerInstanceID) {
			best = &candidate{instance: worker, agentID: agentID, agentVersion: agentVersion}
			bestCount = count
		}
	}
	return best
}

func (s *Service) logSandboxAdmissionDenied(node *execution.NodeExecution, run *execution.Run, now time.Time) {
	const logInterval = 5 * time.Minute
	s.admissionMu.Lock()
	if last, ok := s.admissionLogged[node.ID]; ok && now.Sub(last) < logInterval {
		s.admissionMu.Unlock()
		return
	}
	if len(s.admissionLogged) >= 10000 {
		s.admissionLogged = make(map[string]time.Time)
	}
	s.admissionLogged[node.ID] = now
	s.admissionMu.Unlock()

	s.logger.Warn("sandbox admission denied",
		"node_execution_id", node.ID,
		"node_id", node.NodeID,
		"run_id", node.RunID,
		"tenant_id", run.TenantID,
		"workflow_id", run.WorkflowID,
		"isolation_level", node.SandboxPolicy.IsolationLevel,
		"reason", "no worker sandbox support matches policy")
}

func supportsSandbox(worker *registry.WorkerInstance, policy *sandbox.Policy) bool {
	support, err := sandbox.DecodeSupport(worker.SandboxSupport)
	if err != nil || support == nil {
		return false
	}
	return support.Supports(*policy)
}

type advertisement struct {
	AgentID      string `json:"agent_id"`
	AgentVersion string `json:"agent_version"`
	Capabilities []struct {
		CapabilityType string `json:"capability_type"`
	} `json:"capabilities"`
}

func matchAdvertisement(raw json.RawMessage, taskType, agent string) (string, string, bool) {
	var advertisements []advertisement
	if err := json.Unmarshal(raw, &advertisements); err != nil {
		return "", "", false
	}
	sort.SliceStable(advertisements, func(i, j int) bool {
		return advertisements[i].AgentID < advertisements[j].AgentID
	})
	for _, ad := range advertisements {
		if agent != "" && ad.AgentID != agent {
			continue
		}
		if ad.AgentID == "" || ad.AgentVersion == "" {
			continue
		}
		for _, capability := range ad.Capabilities {
			if capability.CapabilityType == taskType {
				return ad.AgentID, ad.AgentVersion, true
			}
		}
	}
	return "", "", false
}
