// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package execution

import (
	"fmt"
	"strings"
	"time"
)

// NodeExecution 是运行中单个节点的持久化执行状态。
type NodeExecution struct {
	ID           string
	RunID        string
	NodeID       string
	TaskType     string
	Agent        string
	State        NodeState
	Attempt      int
	FencingToken int64
	Revision     uint64
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// NewNodeParams 是创建节点执行的输入。
type NewNodeParams struct {
	ID       string
	RunID    string
	NodeID   string
	TaskType string
	Agent    string
	State    NodeState
	Now      time.Time
}

// NewNode 创建节点执行；入口节点为 READY，其余依赖节点由应用层置为 PENDING。
func NewNode(params NewNodeParams) (*NodeExecution, error) {
	id := strings.TrimSpace(params.ID)
	runID := strings.TrimSpace(params.RunID)
	nodeID := strings.TrimSpace(params.NodeID)
	taskType := strings.TrimSpace(params.TaskType)

	switch {
	case id == "":
		return nil, fmt.Errorf("execution: node execution id must not be empty")
	case runID == "":
		return nil, fmt.Errorf("execution: run id must not be empty")
	case nodeID == "":
		return nil, fmt.Errorf("execution: node id must not be empty")
	case taskType == "":
		return nil, fmt.Errorf("execution: task type must not be empty")
	case params.State != NodePending && params.State != NodeReady:
		return nil, fmt.Errorf("execution: node %s must start PENDING or READY, got %s", nodeID, params.State)
	case params.Now.IsZero():
		return nil, fmt.Errorf("execution: creation time must not be zero")
	}

	now := params.Now.UTC()
	return &NodeExecution{
		ID:        id,
		RunID:     runID,
		NodeID:    nodeID,
		TaskType:  taskType,
		Agent:     strings.TrimSpace(params.Agent),
		State:     params.State,
		Revision:  1,
		CreatedAt: now,
		UpdatedAt: now,
	}, nil
}

// TransitionTo 校验迁移并递增版本号。
func (n *NodeExecution) TransitionTo(next NodeState, now time.Time) error {
	if now.IsZero() {
		return fmt.Errorf("execution: transition time must not be zero")
	}
	if err := nodeMachine.Ensure(n.State, next); err != nil {
		return err
	}
	n.State = next
	n.Revision++
	n.UpdatedAt = now.UTC()
	return nil
}

// Cancel 将未终结的节点置为 CANCELLED。
func (n *NodeExecution) Cancel(now time.Time) error {
	if n.State.Terminal() {
		return fmt.Errorf("execution: node %s is already terminal in state %s", n.NodeID, n.State)
	}
	return n.TransitionTo(NodeCancelled, now)
}

// Clone 返回聚合副本。
func (n *NodeExecution) Clone() *NodeExecution {
	clone := *n
	return &clone
}
