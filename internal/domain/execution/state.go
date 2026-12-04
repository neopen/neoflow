// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package execution 定义 Workflow Run 与节点执行的运行时聚合。
package execution

import (
	"fmt"

	"github.com/neopen/neoflow/internal/domain/statemachine"
)

// RunState 是一次工作流运行的生命周期状态，跨服务以 Shared Contracts 为准。
type RunState string

// 运行状态。
const (
	RunRunning    RunState = "RUNNING"
	RunPausing    RunState = "PAUSING"
	RunPaused     RunState = "PAUSED"
	RunCancelling RunState = "CANCELLING"
	RunCancelled  RunState = "CANCELLED"
	RunSucceeded  RunState = "SUCCEEDED"
	RunFailed     RunState = "FAILED"
	RunTimedOut   RunState = "TIMED_OUT"
)

var runMachine = mustRunMachine()

func mustRunMachine() *statemachine.Machine[RunState] {
	machine, err := statemachine.New("workflow_run", []statemachine.Transition[RunState]{
		{From: RunRunning, To: RunPausing},
		{From: RunRunning, To: RunCancelling},
		{From: RunRunning, To: RunSucceeded},
		{From: RunRunning, To: RunFailed},
		{From: RunRunning, To: RunTimedOut},
		{From: RunPausing, To: RunPaused},
		{From: RunPausing, To: RunCancelling},
		{From: RunPausing, To: RunFailed},
		{From: RunPaused, To: RunRunning},
		{From: RunPaused, To: RunCancelling},
		{From: RunCancelling, To: RunCancelled},
		{From: RunCancelling, To: RunFailed},
	})
	if err != nil {
		panic(fmt.Sprintf("workflow run state machine: %v", err))
	}
	return machine
}

// CanTransitionTo 判断运行状态迁移是否合法。
func (s RunState) CanTransitionTo(next RunState) bool {
	return runMachine.CanTransition(s, next)
}

// Terminal 判断运行是否进入终态。
func (s RunState) Terminal() bool {
	switch s {
	case RunCancelled, RunSucceeded, RunFailed, RunTimedOut:
		return true
	case RunRunning, RunPausing, RunPaused, RunCancelling:
		return false
	default:
		return false
	}
}

// NodeState 是节点执行在一次运行内的状态。
type NodeState string

// 节点执行状态；READY 表示依赖已满足、等待调度。
const (
	NodePending   NodeState = "PENDING"
	NodeReady     NodeState = "READY"
	NodeRunning   NodeState = "RUNNING"
	NodeSucceeded NodeState = "SUCCEEDED"
	NodeFailed    NodeState = "FAILED"
	NodeCancelled NodeState = "CANCELLED"
	NodeTimedOut  NodeState = "TIMED_OUT"
)

var nodeMachine = mustNodeMachine()

func mustNodeMachine() *statemachine.Machine[NodeState] {
	machine, err := statemachine.New("node_execution", []statemachine.Transition[NodeState]{
		{From: NodePending, To: NodeReady},
		{From: NodePending, To: NodeCancelled},
		{From: NodeReady, To: NodeRunning},
		{From: NodeReady, To: NodeCancelled},
		{From: NodeRunning, To: NodeReady},
		{From: NodeRunning, To: NodeSucceeded},
		{From: NodeRunning, To: NodeFailed},
		{From: NodeRunning, To: NodeCancelled},
		{From: NodeRunning, To: NodeTimedOut},
	})
	if err != nil {
		panic(fmt.Sprintf("node execution state machine: %v", err))
	}
	return machine
}

// CanTransitionTo 判断节点状态迁移是否合法。
func (s NodeState) CanTransitionTo(next NodeState) bool {
	return nodeMachine.CanTransition(s, next)
}

// Terminal 判断节点是否进入终态。
func (s NodeState) Terminal() bool {
	switch s {
	case NodeSucceeded, NodeFailed, NodeCancelled, NodeTimedOut:
		return true
	case NodePending, NodeReady, NodeRunning:
		return false
	default:
		return false
	}
}
