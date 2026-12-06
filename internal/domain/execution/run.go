// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package execution

import (
	"fmt"
	"strings"
	"time"
)

// Run 是一次工作流运行，引用不可变定义版本并持有整体生命周期状态。
type Run struct {
	ID                string
	TenantID          string
	WorkflowID        string
	DefinitionVersion string
	State             RunState
	Revision          uint64
	CreatedAt         time.Time
	StartedAt         time.Time
	UpdatedAt         time.Time
	FinishedAt        *time.Time
}

// NewRunParams 是创建运行的输入。
type NewRunParams struct {
	ID                string
	TenantID          string
	WorkflowID        string
	DefinitionVersion string
	Now               time.Time
}

// NewRun 创建处于 RUNNING 的运行；启动前的工作流状态由应用层校验。
func NewRun(params NewRunParams) (*Run, error) {
	id := strings.TrimSpace(params.ID)
	tenantID := strings.TrimSpace(params.TenantID)
	workflowID := strings.TrimSpace(params.WorkflowID)
	version := strings.TrimSpace(params.DefinitionVersion)

	switch {
	case id == "":
		return nil, fmt.Errorf("execution: run id must not be empty")
	case tenantID == "":
		return nil, fmt.Errorf("execution: tenant id must not be empty")
	case workflowID == "":
		return nil, fmt.Errorf("execution: workflow id must not be empty")
	case version == "":
		return nil, fmt.Errorf("execution: definition version must not be empty")
	case params.Now.IsZero():
		return nil, fmt.Errorf("execution: creation time must not be zero")
	}

	now := params.Now.UTC()
	return &Run{
		ID:                id,
		TenantID:          tenantID,
		WorkflowID:        workflowID,
		DefinitionVersion: version,
		State:             RunRunning,
		Revision:          1,
		CreatedAt:         now,
		StartedAt:         now,
		UpdatedAt:         now,
	}, nil
}

// TransitionTo 校验迁移并递增版本号。
func (r *Run) TransitionTo(next RunState, now time.Time) error {
	if now.IsZero() {
		return fmt.Errorf("execution: transition time must not be zero")
	}
	if err := runMachine.Ensure(r.State, next); err != nil {
		return err
	}
	r.State = next
	r.Revision++
	r.UpdatedAt = now.UTC()
	return nil
}

// Cancel 将运行推进到终态 CANCELLED，保留 CANCELLING 中间状态。
func (r *Run) Cancel(now time.Time) error {
	if r.State.Terminal() {
		return fmt.Errorf("execution: run %s is already terminal in state %s", r.ID, r.State)
	}
	switch r.State {
	case RunCancelling:
	case RunRunning, RunPausing, RunPaused:
		if err := r.TransitionTo(RunCancelling, now); err != nil {
			return err
		}
	case RunCancelled, RunSucceeded, RunFailed, RunTimedOut:
		return fmt.Errorf("execution: run %s is already terminal in state %s", r.ID, r.State)
	}
	if err := r.TransitionTo(RunCancelled, now); err != nil {
		return err
	}
	finished := now.UTC()
	r.FinishedAt = &finished
	return nil
}

// Pause 将运行推进到 PAUSING；非法状态返回状态机错误。
func (r *Run) Pause(now time.Time) error {
	return r.TransitionTo(RunPausing, now)
}

// MarkPaused 在控制面确认执行面已暂停后推进 PAUSING -> PAUSED。
func (r *Run) MarkPaused(now time.Time) error {
	return r.TransitionTo(RunPaused, now)
}

// Resume 将 PAUSED 运行恢复为 RUNNING。
func (r *Run) Resume(now time.Time) error {
	return r.TransitionTo(RunRunning, now)
}

// Finish 将运行推进到成功或失败终态。
func (r *Run) Finish(state RunState, now time.Time) error {
	if state != RunSucceeded && state != RunFailed && state != RunTimedOut {
		return fmt.Errorf("execution: invalid finish state %s", state)
	}
	if err := r.TransitionTo(state, now); err != nil {
		return err
	}
	finished := now.UTC()
	r.FinishedAt = &finished
	return nil
}

// Clone 返回聚合副本。
func (r *Run) Clone() *Run {
	clone := *r
	if r.FinishedAt != nil {
		finished := *r.FinishedAt
		clone.FinishedAt = &finished
	}
	return &clone
}
