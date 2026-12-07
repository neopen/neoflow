// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package workflowapp 编排 Workflow 生命周期用例。
package workflowapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/definition"
	"github.com/neopen/neoflow/internal/domain/assignment"
	controldomain "github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/protocol"
)

var (
	// ErrDefinitionNameMismatch 表示待发布定义与工作流名称不一致。
	ErrDefinitionNameMismatch = errors.New("definition name does not match workflow")
	// ErrDefinitionVersionNotAdvanced 表示待发布版本未高于当前版本。
	ErrDefinitionVersionNotAdvanced = errors.New("definition version must be greater than current")
)

const (
	// EventWorkflowCreated 表示工作流已创建并进入 READY。
	EventWorkflowCreated = "workflow.created"
	// EventWorkflowStarted 表示工作流已启动。
	EventWorkflowStarted = "workflow.started"
	// EventWorkflowCancelled 表示工作流已取消。
	EventWorkflowCancelled = "workflow.cancelled"

	subjectWorkflow        = "workflow"
	defaultContractVersion = "0.3.0"
	controlApplyTimeout    = time.Minute
)

// Service 编排 Workflow 用例，依赖以端口注入，便于替换存储与测试。
type Service struct {
	tx              ports.Transactor
	ids             ports.IDGenerator
	clock           ports.Clock
	contractVersion string
}

// NewService 构造用例服务，所有依赖必须非空。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock) (*Service, error) {
	if tx == nil || ids == nil || clock == nil {
		return nil, fmt.Errorf("workflow service: dependencies must not be nil")
	}
	return &Service{tx: tx, ids: ids, clock: clock, contractVersion: defaultContractVersion}, nil
}

// WithContractVersion 注入当前契约版本；空值保留默认。
func (s *Service) WithContractVersion(version string) *Service {
	if version != "" {
		s.contractVersion = version
	}
	return s
}

// CreateInput 是创建工作流的输入参数。
type CreateInput struct {
	TenantID string
	// Document 是 neoflow.io/v1alpha1 YAML 定义，名称与版本由文档自身决定。
	Document []byte
}

// Create 校验 YAML 定义后，在同一事务内写入聚合、不可变定义版本与 outbox 事件。
// 工作流进入 READY；任何校验或写入失败都不留下部分数据。
func (s *Service) Create(ctx context.Context, input CreateInput) (*workflow.Workflow, error) {
	parsed, err := definition.Parse(input.Document)
	if err != nil {
		return nil, fmt.Errorf("parse definition: %w", err)
	}

	workflowID, err := s.ids.New()
	if err != nil {
		return nil, fmt.Errorf("generate workflow id: %w", err)
	}
	definitionID, err := s.ids.New()
	if err != nil {
		return nil, fmt.Errorf("generate definition id: %w", err)
	}
	now := s.clock.Now()

	aggregate, err := workflow.New(workflow.NewParams{
		ID:                workflowID,
		TenantID:          input.TenantID,
		Name:              parsed.Name,
		DefinitionVersion: strconv.FormatUint(parsed.Version, 10),
		Now:               now,
	})
	if err != nil {
		return nil, err
	}
	if err := aggregate.TransitionTo(workflow.StatusReady, now); err != nil {
		return nil, err
	}

	snapshot := ports.Definition{
		ID:         definitionID,
		WorkflowID: workflowID,
		Version:    parsed.Version,
		Name:       parsed.Name,
		Nodes:      parsed.Graph.Nodes(),
		Edges:      parsed.Graph.Edges(),
		CreatedAt:  now,
	}
	event, err := s.newEvent(EventWorkflowCreated, aggregate, now)
	if err != nil {
		return nil, err
	}
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if err := store.Workflows().Create(ctx, aggregate); err != nil {
			return err
		}
		if err := store.Definitions().Create(ctx, snapshot); err != nil {
			return err
		}
		return store.Outbox().Append(ctx, event)
	}); err != nil {
		return nil, fmt.Errorf("create workflow: %w", err)
	}
	return aggregate, nil
}

// Get 按租户查询工作流。
func (s *Service) Get(ctx context.Context, tenantID, workflowID string) (*workflow.Workflow, error) {
	var result *workflow.Workflow
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		result = item
		return nil
	}); err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return result, nil
}

// GetDefinition 按租户查询指定版本的定义快照；定义本身无租户字段，
// 先校验工作流归属，避免跨租户读取。
func (s *Service) GetDefinition(ctx context.Context, tenantID, workflowID string, version uint64) (ports.Definition, error) {
	var result ports.Definition
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if _, err := store.Workflows().Get(ctx, tenantID, workflowID); err != nil {
			return err
		}
		item, err := store.Definitions().Get(ctx, workflowID, version)
		if err != nil {
			return err
		}
		result = item
		return nil
	}); err != nil {
		return ports.Definition{}, fmt.Errorf("get definition: %w", err)
	}
	return result, nil
}

// DefinitionView 组合工作流摘要与当前定义版本投影，供对外查询一次读取。
type DefinitionView struct {
	Workflow   *workflow.Workflow
	Definition ports.Definition
}

// GetDefinitionView 在同一事务内读取租户下的工作流与当前定义版本，避免摘要与投影错位。
func (s *Service) GetDefinitionView(ctx context.Context, tenantID, workflowID string) (DefinitionView, error) {
	var result DefinitionView
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		version, err := strconv.ParseUint(item.DefinitionVersion, 10, 64)
		if err != nil {
			return fmt.Errorf("workflow %s: invalid stored definition version %q: %w", item.ID, item.DefinitionVersion, err)
		}
		snapshot, err := store.Definitions().Get(ctx, workflowID, version)
		if err != nil {
			return err
		}
		result = DefinitionView{Workflow: item, Definition: snapshot}
		return nil
	}); err != nil {
		return DefinitionView{}, fmt.Errorf("get definition view: %w", err)
	}
	return result, nil
}

// PublishDefinition 为未运行的工作流发布更高版本的定义，定义快照与
// 聚合指向在同一事务内写入；版本必须单调递增且名称保持一致。
func (s *Service) PublishDefinition(ctx context.Context, tenantID, workflowID string, document []byte) (*workflow.Workflow, error) {
	parsed, err := definition.Parse(document)
	if err != nil {
		return nil, fmt.Errorf("parse definition: %w", err)
	}
	definitionID, err := s.ids.New()
	if err != nil {
		return nil, fmt.Errorf("generate definition id: %w", err)
	}
	now := s.clock.Now()

	var updated *workflow.Workflow
	err = s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		if item.Name != parsed.Name {
			return fmt.Errorf("%w: workflow %q, definition %q", ErrDefinitionNameMismatch, item.Name, parsed.Name)
		}
		current, err := strconv.ParseUint(item.DefinitionVersion, 10, 64)
		if err != nil {
			return fmt.Errorf("workflow %s: invalid stored definition version %q: %w", item.ID, item.DefinitionVersion, err)
		}
		if parsed.Version <= current {
			return fmt.Errorf("%w: current %d, incoming %d", ErrDefinitionVersionNotAdvanced, current, parsed.Version)
		}

		expectedRevision := item.Revision
		if err := item.PublishDefinition(strconv.FormatUint(parsed.Version, 10), now); err != nil {
			return err
		}
		if err := store.Workflows().Update(ctx, item, expectedRevision); err != nil {
			return err
		}
		snapshot := ports.Definition{
			ID:         definitionID,
			WorkflowID: workflowID,
			Version:    parsed.Version,
			Name:       parsed.Name,
			Nodes:      parsed.Graph.Nodes(),
			Edges:      parsed.Graph.Edges(),
			CreatedAt:  now,
		}
		if err := store.Definitions().Create(ctx, snapshot); err != nil {
			return err
		}
		updated = item
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("publish definition: %w", err)
	}
	return updated, nil
}

// RunView 组合一次运行及其节点执行状态。
type RunView struct {
	Run   *execution.Run
	Nodes []*execution.NodeExecution
}

// StartRun 为 READY 工作流创建运行并初始化节点执行；重复启动返回现有活动运行。
func (s *Service) StartRun(ctx context.Context, tenantID, workflowID string) (RunView, error) {
	now := s.clock.Now()
	var view RunView

	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		active, err := store.Runs().GetActive(ctx, tenantID, workflowID)
		switch {
		case err == nil:
			nodes, err := store.Nodes().ListByRun(ctx, active.ID)
			if err != nil {
				return err
			}
			view = RunView{Run: active, Nodes: nodes}
			return nil
		case !errors.Is(err, ports.ErrNotFound):
			return err
		}

		expectedRevision := item.Revision
		if err := item.TransitionTo(workflow.StatusRunning, now); err != nil {
			return err
		}
		version, err := strconv.ParseUint(item.DefinitionVersion, 10, 64)
		if err != nil {
			return fmt.Errorf("workflow %s: invalid stored definition version %q: %w", item.ID, item.DefinitionVersion, err)
		}
		snapshot, err := store.Definitions().Get(ctx, workflowID, version)
		if err != nil {
			return err
		}
		graph, err := dag.New(snapshot.Nodes, snapshot.Edges)
		if err != nil {
			return fmt.Errorf("workflow %s: rebuild graph: %w", item.ID, err)
		}
		entries := make(map[string]struct{}, len(graph.EntryNodes()))
		for _, nodeID := range graph.EntryNodes() {
			entries[nodeID] = struct{}{}
		}

		runID, err := s.ids.New()
		if err != nil {
			return fmt.Errorf("generate run id: %w", err)
		}
		run, err := execution.NewRun(execution.NewRunParams{
			ID:                runID,
			TenantID:          tenantID,
			WorkflowID:        workflowID,
			DefinitionVersion: item.DefinitionVersion,
			Now:               now,
		})
		if err != nil {
			return err
		}

		nodes := make([]*execution.NodeExecution, 0, len(snapshot.Nodes))
		for _, node := range snapshot.Nodes {
			nodeID, err := s.ids.New()
			if err != nil {
				return fmt.Errorf("generate node execution id: %w", err)
			}
			state := execution.NodePending
			if _, ok := entries[node.ID]; ok {
				state = execution.NodeReady
			}
			nodeExecution, err := execution.NewNode(execution.NewNodeParams{
				ID:             nodeID,
				RunID:          runID,
				NodeID:         node.ID,
				TaskType:       node.TaskType,
				Agent:          node.Agent,
				ExecutionTrust: node.ExecutionTrust,
				SandboxPolicy:  node.SandboxPolicy,
				Priority:       node.Priority,
				Timeout:        node.Timeout,
				MaxAttempts:    node.MaxAttempts,
				RetryBackoff:   node.RetryBackoff,
				State:          state,
				Now:            now,
			})
			if err != nil {
				return err
			}
			nodes = append(nodes, nodeExecution)
		}

		if err := store.Workflows().Update(ctx, item, expectedRevision); err != nil {
			return err
		}
		if err := store.Runs().Create(ctx, run); err != nil {
			return err
		}
		if err := store.Nodes().CreateMany(ctx, nodes); err != nil {
			return err
		}
		event, err := s.newRunEvent(EventWorkflowStarted, item, run, now)
		if err != nil {
			return err
		}
		if err := store.Outbox().Append(ctx, event); err != nil {
			return err
		}
		view = RunView{Run: run, Nodes: nodes}
		return nil
	})
	if err != nil {
		return RunView{}, fmt.Errorf("start workflow run: %w", err)
	}
	return view, nil
}

// GetRun 按租户查询运行及节点执行状态。
func (s *Service) GetRun(ctx context.Context, tenantID, workflowID, runID string) (RunView, error) {
	var view RunView
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		run, err := store.Runs().Get(ctx, tenantID, workflowID, runID)
		if err != nil {
			return err
		}
		nodes, err := store.Nodes().ListByRun(ctx, runID)
		if err != nil {
			return err
		}
		view = RunView{Run: run, Nodes: nodes}
		return nil
	}); err != nil {
		return RunView{}, fmt.Errorf("get workflow run: %w", err)
	}
	return view, nil
}

// ListRuns 返回工作流最近的运行，按创建时间倒序。
func (s *Service) ListRuns(ctx context.Context, tenantID, workflowID string, limit int) ([]*execution.Run, error) {
	var runs []*execution.Run
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if _, err := store.Workflows().Get(ctx, tenantID, workflowID); err != nil {
			return err
		}
		items, err := store.Runs().List(ctx, tenantID, workflowID, limit)
		if err != nil {
			return err
		}
		runs = items
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list workflow runs: %w", err)
	}
	return runs, nil
}

func (s *Service) appendControlRequests(
	ctx context.Context,
	store ports.Store,
	assignments []*assignment.Assignment,
	command string,
	now time.Time,
) error {
	messageType := ""
	switch command {
	case "CANCEL":
		messageType = protocol.TypeExecutionCancel
	case "PAUSE":
		messageType = protocol.TypeExecutionPause
	case "RESUME":
		messageType = protocol.TypeExecutionResume
	default:
		return fmt.Errorf("unsupported control command %q", command)
	}
	for _, record := range assignments {
		deadline := now.Add(controlApplyTimeout)
		controlID, payload, err := s.newControlRequest(record, command, now, deadline)
		if err != nil {
			return err
		}
		controlRecord, err := controldomain.New(controldomain.NewParams{
			ID:              controlID,
			TenantID:        record.TenantID,
			WorkflowID:      record.WorkflowID,
			RunID:           record.RunID,
			AssignmentID:    record.ID,
			ExecutionID:     record.ExecutionID,
			CommandType:     command,
			FencingToken:    record.FencingToken,
			RequestedAt:     now,
			ApplyDeadlineAt: &deadline,
		})
		if err != nil {
			return err
		}
		if err := store.Controls().Create(ctx, controlRecord); err != nil {
			return err
		}
		if err := store.Outbox().Append(ctx, ports.OutboxMessage{
			ID:          controlID,
			Type:        messageType,
			Topic:       protocol.TopicExecutionControlPrefix + record.WorkerInstanceID,
			SubjectType: "assignment",
			SubjectID:   record.ID,
			OccurredAt:  now,
			Payload:     payload,
		}); err != nil {
			return err
		}
	}
	return nil
}

// CancelRun 幂等取消运行及其未终结节点，并同步工作流状态。
func (s *Service) CancelRun(ctx context.Context, tenantID, workflowID, runID string) (RunView, error) {
	now := s.clock.Now()
	var view RunView

	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		run, err := store.Runs().Get(ctx, tenantID, workflowID, runID)
		if err != nil {
			return err
		}
		nodes, err := store.Nodes().ListByRun(ctx, runID)
		if err != nil {
			return err
		}
		if run.State.Terminal() {
			view = RunView{Run: run, Nodes: nodes}
			return nil
		}

		expectedRunRevision := run.Revision
		if err := run.Cancel(now); err != nil {
			return err
		}
		assignments, err := store.Assignments().ListActiveByRun(ctx, runID)
		if err != nil {
			return err
		}
		for _, record := range assignments {
			expectedAssignmentRevision := record.Revision
			if err := record.Revoke(now); err != nil {
				return err
			}
			if err := store.Assignments().Update(ctx, record, expectedAssignmentRevision); err != nil {
				return err
			}
		}
		if err := s.appendControlRequests(ctx, store, assignments, "CANCEL", now); err != nil {
			return err
		}
		for _, node := range nodes {
			if node.State.Terminal() {
				continue
			}
			expectedNodeRevision := node.Revision
			if err := node.Cancel(now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNodeRevision); err != nil {
				return err
			}
		}
		if err := store.Runs().Update(ctx, run, expectedRunRevision); err != nil {
			return err
		}

		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		if !item.Status.Terminal() {
			expectedWorkflowRevision := item.Revision
			if item.Status != workflow.StatusCancelling {
				if err := item.TransitionTo(workflow.StatusCancelling, now); err != nil {
					return err
				}
			}
			if err := item.TransitionTo(workflow.StatusCancelled, now); err != nil {
				return err
			}
			if err := store.Workflows().Update(ctx, item, expectedWorkflowRevision); err != nil {
				return err
			}
		}

		event, err := s.newRunEvent(EventWorkflowCancelled, item, run, now)
		if err != nil {
			return err
		}
		if err := store.Outbox().Append(ctx, event); err != nil {
			return err
		}
		view = RunView{Run: run, Nodes: nodes}
		return nil
	})
	if err != nil {
		return RunView{}, fmt.Errorf("cancel workflow run: %w", err)
	}
	return view, nil
}

// PauseRun 请求暂停运行；有活动授权时等待执行面结果，无活动授权时直接进入 PAUSED。
func (s *Service) PauseRun(ctx context.Context, tenantID, workflowID, runID string) (RunView, error) {
	now := s.clock.Now()
	var view RunView
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		run, err := store.Runs().Get(ctx, tenantID, workflowID, runID)
		if err != nil {
			return err
		}
		nodes, err := store.Nodes().ListByRun(ctx, runID)
		if err != nil {
			return err
		}
		if run.State == execution.RunPaused || run.State == execution.RunPausing {
			view = RunView{Run: run, Nodes: nodes}
			return nil
		}
		expectedRunRevision := run.Revision
		if err := run.Pause(now); err != nil {
			return err
		}
		assignments, err := store.Assignments().ListActiveByRun(ctx, runID)
		if err != nil {
			return err
		}
		if len(assignments) == 0 {
			if err := run.MarkPaused(now); err != nil {
				return err
			}
		} else if err := s.appendControlRequests(ctx, store, assignments, "PAUSE", now); err != nil {
			return err
		}
		if err := store.Runs().Update(ctx, run, expectedRunRevision); err != nil {
			return err
		}

		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		if item.Status == workflow.StatusRunning {
			expectedWorkflowRevision := item.Revision
			if err := item.TransitionTo(workflow.StatusPausing, now); err != nil {
				return err
			}
			if len(assignments) == 0 {
				if err := item.TransitionTo(workflow.StatusPaused, now); err != nil {
					return err
				}
			}
			if err := store.Workflows().Update(ctx, item, expectedWorkflowRevision); err != nil {
				return err
			}
		}
		view = RunView{Run: run, Nodes: nodes}
		return nil
	}); err != nil {
		return RunView{}, fmt.Errorf("pause workflow run: %w", err)
	}
	return view, nil
}

// ResumeRun 将 PAUSED 运行恢复为 RUNNING，并向活动授权下发 RESUME。
func (s *Service) ResumeRun(ctx context.Context, tenantID, workflowID, runID string) (RunView, error) {
	now := s.clock.Now()
	var view RunView
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		run, err := store.Runs().Get(ctx, tenantID, workflowID, runID)
		if err != nil {
			return err
		}
		nodes, err := store.Nodes().ListByRun(ctx, runID)
		if err != nil {
			return err
		}
		if run.State == execution.RunRunning {
			view = RunView{Run: run, Nodes: nodes}
			return nil
		}
		expectedRunRevision := run.Revision
		if err := run.Resume(now); err != nil {
			return err
		}
		assignments, err := store.Assignments().ListActiveByRun(ctx, runID)
		if err != nil {
			return err
		}
		nodesByID := make(map[string]*execution.NodeExecution, len(nodes))
		for _, node := range nodes {
			nodesByID[node.ID] = node
		}
		for _, record := range assignments {
			node := nodesByID[record.NodeExecutionID]
			if node == nil || node.State != execution.NodeRunning {
				continue
			}
			expectedNodeRevision := node.Revision
			if err := node.ResetTimeout(now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNodeRevision); err != nil {
				return err
			}
		}
		if err := s.appendControlRequests(ctx, store, assignments, "RESUME", now); err != nil {
			return err
		}
		if err := store.Runs().Update(ctx, run, expectedRunRevision); err != nil {
			return err
		}

		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		if item.Status == workflow.StatusPaused {
			expectedWorkflowRevision := item.Revision
			if err := item.TransitionTo(workflow.StatusRunning, now); err != nil {
				return err
			}
			if err := store.Workflows().Update(ctx, item, expectedWorkflowRevision); err != nil {
				return err
			}
		}
		view = RunView{Run: run, Nodes: nodes}
		return nil
	}); err != nil {
		return RunView{}, fmt.Errorf("resume workflow run: %w", err)
	}
	return view, nil
}

func (s *Service) newRunEvent(eventType string, item *workflow.Workflow, run *execution.Run, now time.Time) (ports.OutboxMessage, error) {
	eventID, err := s.ids.New()
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("generate event id: %w", err)
	}
	payload, err := json.Marshal(struct {
		WorkflowID string          `json:"workflow_id"`
		RunID      string          `json:"run_id"`
		TenantID   string          `json:"tenant_id"`
		Status     workflow.Status `json:"status"`
	}{
		WorkflowID: item.ID,
		RunID:      run.ID,
		TenantID:   item.TenantID,
		Status:     item.Status,
	})
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("encode event payload: %w", err)
	}
	return ports.OutboxMessage{
		ID:          eventID,
		Type:        eventType,
		SubjectType: subjectWorkflow,
		SubjectID:   item.ID,
		OccurredAt:  now.UTC(),
		Payload:     payload,
	}, nil
}

func (s *Service) newEvent(eventType string, item *workflow.Workflow, now time.Time) (ports.OutboxMessage, error) {
	eventID, err := s.ids.New()
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("generate event id: %w", err)
	}
	payload, err := json.Marshal(struct {
		WorkflowID string          `json:"workflow_id"`
		TenantID   string          `json:"tenant_id"`
		Status     workflow.Status `json:"status"`
	}{
		WorkflowID: item.ID,
		TenantID:   item.TenantID,
		Status:     item.Status,
	})
	if err != nil {
		return ports.OutboxMessage{}, fmt.Errorf("encode event payload: %w", err)
	}
	return ports.OutboxMessage{
		ID:          eventID,
		Type:        eventType,
		SubjectType: subjectWorkflow,
		SubjectID:   item.ID,
		OccurredAt:  now.UTC(),
		Payload:     payload,
	}, nil
}
