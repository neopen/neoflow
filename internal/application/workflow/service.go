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
	"github.com/neopen/neoflow/internal/domain/workflow"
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
