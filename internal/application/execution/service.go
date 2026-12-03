// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package executionapp 处理执行面确认与结果，并推进持久化 DAG。
package executionapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

const (
	// EventWorkflowSucceeded 表示运行全部节点成功。
	EventWorkflowSucceeded = "workflow.succeeded"
	// EventWorkflowFailed 表示运行因节点失败或拒绝而终止。
	EventWorkflowFailed = "workflow.failed"

	subjectWorkflow = "workflow"
)

// Service 消费执行面确认与结果，维护节点、运行与工作流状态。
type Service struct {
	tx    ports.Transactor
	ids   ports.IDGenerator
	clock ports.Clock
}

// NewService 构造执行结果服务。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock) (*Service, error) {
	if tx == nil || ids == nil || clock == nil {
		return nil, errors.New("execution service: dependencies must not be nil")
	}
	return &Service{tx: tx, ids: ids, clock: clock}, nil
}

// AcknowledgementInput 是已通过 Schema 校验的授权确认。
type AcknowledgementInput struct {
	AssignmentID     string
	WorkerInstanceID string
	Status           string
	FencingToken     int64
	AcknowledgedAt   time.Time
}

// ResultInput 是已通过 Schema 校验的执行结果。
type ResultInput struct {
	ExecutionID  string
	TaskID       string
	ResultStatus string
	ReportedAt   time.Time
}

// HandleAcknowledgement 确认或拒绝授权；迟到、重复或不匹配的确认被忽略。
func (s *Service) HandleAcknowledgement(ctx context.Context, input AcknowledgementInput) (bool, error) {
	now := s.clock.Now()
	var applied bool
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().Get(ctx, input.AssignmentID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if record.WorkerInstanceID != input.WorkerInstanceID || record.FencingToken != input.FencingToken {
			return nil
		}
		if record.Status != assignment.StatusPending {
			return nil
		}
		expectedRevision := record.Revision
		switch input.Status {
		case string(assignment.StatusAccepted):
			if err := record.Accept(now); err != nil {
				return err
			}
		case string(assignment.StatusRejected):
			if err := record.Reject(now); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: unknown acknowledgement status %q", ports.ErrInvalidMessage, input.Status)
		}
		if err := store.Assignments().Update(ctx, record, expectedRevision); err != nil {
			return err
		}
		applied = true
		if input.Status == string(assignment.StatusRejected) {
			return s.failRun(ctx, store, record, now)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("handle assignment acknowledgement: %w", err)
	}
	return applied, nil
}

// HandleResult 应用执行结果：成功推进下游，失败终止运行并撤销其他授权。
func (s *Service) HandleResult(ctx context.Context, input ResultInput) (bool, error) {
	now := s.clock.Now()
	var applied bool
	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Assignments().GetByExecutionID(ctx, input.ExecutionID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if input.TaskID != "" && record.TaskID != input.TaskID {
			return nil
		}
		if record.Status != assignment.StatusAccepted {
			return nil
		}
		node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
		if err != nil {
			return err
		}
		if node.State != execution.NodeRunning || node.FencingToken != record.FencingToken {
			return nil
		}
		run, err := store.Runs().GetByID(ctx, record.RunID)
		if err != nil {
			return err
		}
		if run.State.Terminal() {
			return nil
		}
		item, err := store.Workflows().Get(ctx, record.TenantID, record.WorkflowID)
		if err != nil {
			return err
		}

		expectedAssignment := record.Revision
		expectedNode := node.Revision
		if err := record.Complete(now); err != nil {
			return err
		}
		if err := store.Assignments().Update(ctx, record, expectedAssignment); err != nil {
			return err
		}

		switch input.ResultStatus {
		case string(execution.NodeSucceeded):
			if err := node.TransitionTo(execution.NodeSucceeded, now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
				return err
			}
			applied = true
			return s.advance(ctx, store, run, item, node, now)
		case string(execution.NodeFailed):
			if err := node.TransitionTo(execution.NodeFailed, now); err != nil {
				return err
			}
			if err := store.Nodes().Update(ctx, node, expectedNode); err != nil {
				return err
			}
			applied = true
			return s.failRunWithReason(ctx, store, run, item, now)
		default:
			return fmt.Errorf("%w: unknown result status %q", ports.ErrInvalidMessage, input.ResultStatus)
		}
	})
	if err != nil {
		return false, fmt.Errorf("handle execution result: %w", err)
	}
	return applied, nil
}

func (s *Service) advance(ctx context.Context, store ports.Store, run *execution.Run, item *workflow.Workflow, finished *execution.NodeExecution, now time.Time) error {
	graph, nodes, err := s.loadGraph(ctx, store, run)
	if err != nil {
		return err
	}
	byID := make(map[string]*execution.NodeExecution, len(nodes))
	for _, node := range nodes {
		byID[node.NodeID] = node
	}
	for _, successor := range graph.Successors(finished.NodeID) {
		if successor == dag.EndNodeID {
			continue
		}
		target, ok := byID[successor]
		if !ok || target.State != execution.NodePending {
			continue
		}
		ready := true
		for _, predecessor := range graph.Predecessors(successor) {
			if predecessor == dag.StartNodeID {
				continue
			}
			current, ok := byID[predecessor]
			if !ok || current.State != execution.NodeSucceeded {
				ready = false
				break
			}
		}
		if !ready {
			continue
		}
		expected := target.Revision
		if err := target.TransitionTo(execution.NodeReady, now); err != nil {
			return err
		}
		if err := store.Nodes().Update(ctx, target, expected); err != nil {
			return err
		}
	}

	allSucceeded := true
	for _, node := range nodes {
		if node.State != execution.NodeSucceeded {
			allSucceeded = false
			break
		}
	}
	if !allSucceeded {
		return nil
	}
	expectedRun := run.Revision
	if err := run.Finish(execution.RunSucceeded, now); err != nil {
		return err
	}
	if err := store.Runs().Update(ctx, run, expectedRun); err != nil {
		return err
	}
	if !item.Status.Terminal() {
		expectedWorkflow := item.Revision
		if err := item.TransitionTo(workflow.StatusSucceeded, now); err != nil {
			return err
		}
		if err := store.Workflows().Update(ctx, item, expectedWorkflow); err != nil {
			return err
		}
	}
	return s.appendWorkflowEvent(ctx, store, EventWorkflowSucceeded, item, run, now)
}

func (s *Service) failRun(ctx context.Context, store ports.Store, record *assignment.Assignment, now time.Time) error {
	run, err := store.Runs().GetByID(ctx, record.RunID)
	if err != nil {
		return err
	}
	item, err := store.Workflows().Get(ctx, record.TenantID, record.WorkflowID)
	if err != nil {
		return err
	}
	node, err := store.Nodes().Get(ctx, record.NodeExecutionID)
	if err != nil {
		return err
	}
	if node.State == execution.NodeRunning {
		expected := node.Revision
		if err := node.TransitionTo(execution.NodeFailed, now); err != nil {
			return err
		}
		if err := store.Nodes().Update(ctx, node, expected); err != nil {
			return err
		}
	}
	return s.failRunWithReason(ctx, store, run, item, now)
}

func (s *Service) failRunWithReason(ctx context.Context, store ports.Store, run *execution.Run, item *workflow.Workflow, now time.Time) error {
	assignments, err := store.Assignments().ListActiveByRun(ctx, run.ID)
	if err != nil {
		return err
	}
	for _, record := range assignments {
		expected := record.Revision
		if err := record.Revoke(now); err != nil {
			return err
		}
		if err := store.Assignments().Update(ctx, record, expected); err != nil {
			return err
		}
	}
	nodes, err := store.Nodes().ListByRun(ctx, run.ID)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if node.State.Terminal() {
			continue
		}
		expected := node.Revision
		if err := node.Cancel(now); err != nil {
			return err
		}
		if err := store.Nodes().Update(ctx, node, expected); err != nil {
			return err
		}
	}
	expectedRun := run.Revision
	if err := run.Finish(execution.RunFailed, now); err != nil {
		return err
	}
	if err := store.Runs().Update(ctx, run, expectedRun); err != nil {
		return err
	}
	if !item.Status.Terminal() {
		expectedWorkflow := item.Revision
		if err := item.TransitionTo(workflow.StatusFailed, now); err != nil {
			return err
		}
		if err := store.Workflows().Update(ctx, item, expectedWorkflow); err != nil {
			return err
		}
	}
	return s.appendWorkflowEvent(ctx, store, EventWorkflowFailed, item, run, now)
}

func (s *Service) loadGraph(ctx context.Context, store ports.Store, run *execution.Run) (*dag.Graph, []*execution.NodeExecution, error) {
	version, err := strconv.ParseUint(run.DefinitionVersion, 10, 64)
	if err != nil {
		return nil, nil, fmt.Errorf("run %s: invalid definition version %q: %w", run.ID, run.DefinitionVersion, err)
	}
	snapshot, err := store.Definitions().Get(ctx, run.WorkflowID, version)
	if err != nil {
		return nil, nil, err
	}
	graph, err := dag.New(snapshot.Nodes, snapshot.Edges)
	if err != nil {
		return nil, nil, err
	}
	nodes, err := store.Nodes().ListByRun(ctx, run.ID)
	if err != nil {
		return nil, nil, err
	}
	return graph, nodes, nil
}

func (s *Service) appendWorkflowEvent(ctx context.Context, store ports.Store, eventType string, item *workflow.Workflow, run *execution.Run, now time.Time) error {
	eventID, err := s.ids.New()
	if err != nil {
		return fmt.Errorf("generate event id: %w", err)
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
		return fmt.Errorf("encode event payload: %w", err)
	}
	return store.Outbox().Append(ctx, ports.OutboxMessage{
		ID:          eventID,
		Type:        eventType,
		SubjectType: subjectWorkflow,
		SubjectID:   item.ID,
		OccurredAt:  now.UTC(),
		Payload:     payload,
	})
}
