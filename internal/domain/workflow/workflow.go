// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package workflow

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const maxNameLength = 256

// Workflow 是工作流定义的聚合根，保存生命周期与乐观锁所需的最小状态。
// 节点定义与版本内容属于独立对象，不在此聚合内。
type Workflow struct {
	ID                string
	TenantID          string
	Name              string
	DefinitionVersion string
	Status            Status
	Revision          uint64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// NewParams 是创建工作流聚合的输入参数。
type NewParams struct {
	ID                string
	TenantID          string
	Name              string
	DefinitionVersion string
	Now               time.Time
}

// New 校验必填字段并创建 DRAFT 状态的工作流。
func New(params NewParams) (*Workflow, error) {
	id := strings.TrimSpace(params.ID)
	tenantID := strings.TrimSpace(params.TenantID)
	name := strings.TrimSpace(params.Name)
	definitionVersion := strings.TrimSpace(params.DefinitionVersion)

	switch {
	case id == "":
		return nil, fmt.Errorf("workflow: id must not be empty")
	case tenantID == "":
		return nil, fmt.Errorf("workflow: tenant id must not be empty")
	case name == "":
		return nil, fmt.Errorf("workflow: name must not be empty")
	case utf8.RuneCountInString(name) > maxNameLength:
		return nil, fmt.Errorf("workflow: name must not exceed %d characters", maxNameLength)
	case definitionVersion == "":
		return nil, fmt.Errorf("workflow: definition version must not be empty")
	case params.Now.IsZero():
		return nil, fmt.Errorf("workflow: creation time must not be zero")
	}

	now := params.Now.UTC()
	return &Workflow{
		ID:                id,
		TenantID:          tenantID,
		Name:              name,
		DefinitionVersion: definitionVersion,
		Status:            StatusDraft,
		Revision:          1,
		CreatedAt:         now,
		UpdatedAt:         now,
	}, nil
}

// TransitionTo 校验状态迁移并递增版本号，时间统一为 UTC。
func (w *Workflow) TransitionTo(next Status, now time.Time) error {
	if now.IsZero() {
		return fmt.Errorf("workflow: transition time must not be zero")
	}
	if err := w.Status.EnsureTransitionTo(next); err != nil {
		return err
	}
	w.Status = next
	w.Revision++
	w.UpdatedAt = now.UTC()
	return nil
}

// PublishDefinition 将工作流指向新的定义版本；仅未运行的 DRAFT/READY 可发布。
// 版本只允许向前移动，具体单调性由应用层校验。
func (w *Workflow) PublishDefinition(version string, now time.Time) error {
	version = strings.TrimSpace(version)
	if version == "" {
		return fmt.Errorf("workflow: definition version must not be empty")
	}
	if now.IsZero() {
		return fmt.Errorf("workflow: publish time must not be zero")
	}
	if w.Status != StatusDraft && w.Status != StatusReady {
		return fmt.Errorf("workflow: cannot publish definition in status %s", w.Status)
	}
	if version == w.DefinitionVersion {
		return fmt.Errorf("workflow: definition version must change, got %s", version)
	}
	w.DefinitionVersion = version
	w.Revision++
	w.UpdatedAt = now.UTC()
	return nil
}

// Clone 返回聚合副本，避免调用方绕过状态机修改内部状态。
func (w *Workflow) Clone() *Workflow {
	clone := *w
	return &clone
}
