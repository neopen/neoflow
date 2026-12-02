// Package workflowapp 编排 Workflow 生命周期用例。
package workflowapp

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

const (
	// EventWorkflowCreated 表示工作流已创建并进入 READY。
	EventWorkflowCreated = "workflow.created"
	// EventWorkflowStarted 表示工作流已启动。
	EventWorkflowStarted = "workflow.started"
	// EventWorkflowCancelled 表示工作流已取消。
	EventWorkflowCancelled = "workflow.cancelled"

	subjectWorkflow = "workflow"
)

// Service 编排 Workflow 用例，依赖以端口注入，便于替换存储与测试。
type Service struct {
	tx    ports.Transactor
	ids   ports.IDGenerator
	clock ports.Clock
}

// NewService 构造用例服务，所有依赖必须非空。
func NewService(tx ports.Transactor, ids ports.IDGenerator, clock ports.Clock) (*Service, error) {
	if tx == nil || ids == nil || clock == nil {
		return nil, fmt.Errorf("workflow service: dependencies must not be nil")
	}
	return &Service{tx: tx, ids: ids, clock: clock}, nil
}

// CreateInput 是创建工作流的输入参数。
type CreateInput struct {
	TenantID          string
	Name              string
	DefinitionVersion string
}

// Create 创建并完成同步校验，工作流进入 READY；校验失败不落库。
func (s *Service) Create(ctx context.Context, input CreateInput) (*workflow.Workflow, error) {
	workflowID, err := s.ids.New()
	if err != nil {
		return nil, fmt.Errorf("generate workflow id: %w", err)
	}
	now := s.clock.Now()

	aggregate, err := workflow.New(workflow.NewParams{
		ID:                workflowID,
		TenantID:          input.TenantID,
		Name:              input.Name,
		DefinitionVersion: input.DefinitionVersion,
		Now:               now,
	})
	if err != nil {
		return nil, err
	}
	if err := aggregate.TransitionTo(workflow.StatusReady, now); err != nil {
		return nil, err
	}

	event, err := s.newEvent(EventWorkflowCreated, aggregate, now)
	if err != nil {
		return nil, err
	}
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		if err := store.Workflows().Create(ctx, aggregate); err != nil {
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

// Start 将就绪的工作流迁移到 RUNNING。
func (s *Service) Start(ctx context.Context, tenantID, workflowID string) (*workflow.Workflow, error) {
	return s.transition(ctx, tenantID, workflowID, workflow.StatusRunning, EventWorkflowStarted)
}

// Cancel 取消工作流，终态由状态机校验。
func (s *Service) Cancel(ctx context.Context, tenantID, workflowID string) (*workflow.Workflow, error) {
	return s.transition(ctx, tenantID, workflowID, workflow.StatusCancelled, EventWorkflowCancelled)
}

func (s *Service) transition(
	ctx context.Context,
	tenantID, workflowID string,
	next workflow.Status,
	eventType string,
) (*workflow.Workflow, error) {
	now := s.clock.Now()
	var updated *workflow.Workflow

	err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		item, err := store.Workflows().Get(ctx, tenantID, workflowID)
		if err != nil {
			return err
		}
		expectedRevision := item.Revision
		if err := item.TransitionTo(next, now); err != nil {
			return err
		}
		if err := store.Workflows().Update(ctx, item, expectedRevision); err != nil {
			return err
		}
		event, err := s.newEvent(eventType, item, now)
		if err != nil {
			return err
		}
		if err := store.Outbox().Append(ctx, event); err != nil {
			return err
		}
		updated = item
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("transition workflow to %s: %w", next, err)
	}
	return updated, nil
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
