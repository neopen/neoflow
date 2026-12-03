// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package workflow 定义工作流聚合与生命周期状态。
package workflow

import (
	"fmt"

	"github.com/neopen/neoflow/internal/domain/statemachine"
)

// Status 是 Workflow 的内部生命周期状态，跨服务状态以 Shared Contracts 为准。
type Status string

// 工作流生命周期状态，跨服务状态以 Shared Contracts 为准。
const (
	StatusDraft      Status = "DRAFT"
	StatusReady      Status = "READY"
	StatusRunning    Status = "RUNNING"
	StatusPausing    Status = "PAUSING"
	StatusPaused     Status = "PAUSED"
	StatusCancelling Status = "CANCELLING"
	StatusCancelled  Status = "CANCELLED"
	StatusSucceeded  Status = "SUCCEEDED"
	StatusFailed     Status = "FAILED"
	StatusTimedOut   Status = "TIMED_OUT"
)

var statusMachine = mustMachine()

// mustMachine 在包初始化时构建静态迁移表，构建失败属于编程错误。
func mustMachine() *statemachine.Machine[Status] {
	machine, err := statemachine.New("workflow", []statemachine.Transition[Status]{
		{From: StatusDraft, To: StatusReady},
		{From: StatusDraft, To: StatusCancelled},
		{From: StatusReady, To: StatusRunning},
		{From: StatusReady, To: StatusCancelled},
		{From: StatusRunning, To: StatusPausing},
		{From: StatusRunning, To: StatusCancelling},
		{From: StatusRunning, To: StatusSucceeded},
		{From: StatusRunning, To: StatusFailed},
		{From: StatusRunning, To: StatusTimedOut},
		{From: StatusPausing, To: StatusPaused},
		{From: StatusPausing, To: StatusCancelled},
		{From: StatusPausing, To: StatusFailed},
		{From: StatusPaused, To: StatusRunning},
		{From: StatusPaused, To: StatusCancelling},
		{From: StatusCancelling, To: StatusCancelled},
		{From: StatusCancelling, To: StatusFailed},
	})
	if err != nil {
		panic(fmt.Sprintf("workflow state machine: %v", err))
	}
	return machine
}

// CanTransitionTo 判断是否存在从当前状态到目标状态的迁移。
func (s Status) CanTransitionTo(next Status) bool {
	return statusMachine.CanTransition(s, next)
}

// EnsureTransitionTo 在迁移非法时返回 InvalidTransitionError。
func (s Status) EnsureTransitionTo(next Status) error {
	return statusMachine.Ensure(s, next)
}

// Terminal 判断状态是否为不可再迁移的终态。
func (s Status) Terminal() bool {
	switch s {
	case StatusCancelled, StatusSucceeded, StatusFailed, StatusTimedOut:
		return true
	case StatusDraft, StatusReady, StatusRunning, StatusPausing, StatusPaused, StatusCancelling:
		return false
	default:
		return false
	}
}
