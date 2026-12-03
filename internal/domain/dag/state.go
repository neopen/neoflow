// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package dag

import (
	"fmt"

	"github.com/neopen/neoflow/internal/domain/statemachine"
)

// NodeState 是节点在一次推进中的生命周期状态。
type NodeState string

// 节点状态；迁移由 nodeMachine 统一守门。
const (
	NodePending   NodeState = "PENDING"
	NodeReady     NodeState = "READY"
	NodeRunning   NodeState = "RUNNING"
	NodeSucceeded NodeState = "SUCCEEDED"
	NodeFailed    NodeState = "FAILED"
)

var nodeMachine = mustNodeMachine()

func mustNodeMachine() *statemachine.Machine[NodeState] {
	machine, err := statemachine.New("dag_node", []statemachine.Transition[NodeState]{
		{From: NodePending, To: NodeReady},
		{From: NodeReady, To: NodeRunning},
		{From: NodeRunning, To: NodeSucceeded},
		{From: NodeRunning, To: NodeFailed},
	})
	if err != nil {
		panic(fmt.Sprintf("dag node state machine: %v", err))
	}
	return machine
}

// CanTransitionTo 判断节点状态迁移是否合法。
func (s NodeState) CanTransitionTo(next NodeState) bool {
	return nodeMachine.CanTransition(s, next)
}

// Terminal 判断节点是否已进入终态。
func (s NodeState) Terminal() bool {
	return s == NodeSucceeded || s == NodeFailed
}

// WorkflowState 是一次推进的整体结果。
type WorkflowState string

// 工作流推进结果。
const (
	WorkflowSucceeded WorkflowState = "SUCCEEDED"
	WorkflowFailed    WorkflowState = "FAILED"
)
