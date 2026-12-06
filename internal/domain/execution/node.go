// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package execution

import (
	"fmt"
	"strings"
	"time"

	"github.com/neopen/neoflow/internal/domain/sandbox"
)

// NodeExecution 是运行中单个节点的持久化执行状态。
type NodeExecution struct {
	ID                string
	RunID             string
	NodeID            string
	TaskType          string
	Agent             string
	ExecutionTrust    sandbox.TrustLevel
	SandboxPolicy     *sandbox.Policy
	Priority          int
	Timeout           time.Duration
	MaxAttempts       int
	RetryBackoff      time.Duration
	AvailableAt       time.Time
	ProgressPercent   float64
	ProgressStage     string
	ProgressMessage   string
	ProgressUpdatedAt time.Time
	ProgressSequence  int64
	State             NodeState
	Attempt           int
	FencingToken      int64
	StartedAt         *time.Time
	Revision          uint64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// NewNodeParams 是创建节点执行的输入。
type NewNodeParams struct {
	ID             string
	RunID          string
	NodeID         string
	TaskType       string
	Agent          string
	ExecutionTrust sandbox.TrustLevel
	SandboxPolicy  *sandbox.Policy
	Priority       int
	Timeout        time.Duration
	MaxAttempts    int
	RetryBackoff   time.Duration
	AvailableAt    time.Time
	State          NodeState
	Now            time.Time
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
	if err := sandbox.ValidateTrust(params.ExecutionTrust, params.SandboxPolicy); err != nil {
		return nil, fmt.Errorf("execution: node %s: %w", nodeID, err)
	}
	if params.Priority < 0 || params.Priority > 100 {
		return nil, fmt.Errorf("execution: node %s priority must be between 0 and 100", nodeID)
	}
	if params.Timeout < 0 || params.RetryBackoff < 0 {
		return nil, fmt.Errorf("execution: node %s timeout and retry backoff must not be negative", nodeID)
	}
	maxAttempts := params.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 1
	}
	if maxAttempts < 1 || maxAttempts > 10 {
		return nil, fmt.Errorf("execution: node %s max attempts must be between 1 and 10", nodeID)
	}
	availableAt := params.AvailableAt
	if availableAt.IsZero() {
		availableAt = params.Now
	}

	now := params.Now.UTC()
	return &NodeExecution{
		ID:             id,
		RunID:          runID,
		NodeID:         nodeID,
		TaskType:       taskType,
		Agent:          strings.TrimSpace(params.Agent),
		ExecutionTrust: params.ExecutionTrust,
		SandboxPolicy:  params.SandboxPolicy.Clone(),
		Priority:       params.Priority,
		Timeout:        params.Timeout,
		MaxAttempts:    maxAttempts,
		RetryBackoff:   params.RetryBackoff,
		AvailableAt:    availableAt.UTC(),
		State:          params.State,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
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
	if next == NodeRunning {
		started := now.UTC()
		n.StartedAt = &started
	}
	n.Revision++
	n.UpdatedAt = now.UTC()
	return nil
}

// RecordProgress 记录较新的执行进度；乱序或更旧的进度被忽略。
func (n *NodeExecution) RecordProgress(percent float64, stage, message string, at time.Time, sequence int64) bool {
	if percent < 0 || percent > 100 || at.IsZero() {
		return false
	}
	if sequence > 0 && n.ProgressSequence > 0 && sequence <= n.ProgressSequence {
		return false
	}
	if !n.ProgressUpdatedAt.IsZero() && at.Before(n.ProgressUpdatedAt) {
		return false
	}
	n.ProgressPercent = percent
	n.ProgressStage = stage
	n.ProgressMessage = message
	n.ProgressUpdatedAt = at.UTC()
	if sequence > n.ProgressSequence {
		n.ProgressSequence = sequence
	}
	n.Revision++
	n.UpdatedAt = at.UTC()
	return true
}

// ScheduleRetry 把失败节点退回 READY，并在退避时间后允许重新调度。
func (n *NodeExecution) ScheduleRetry(now time.Time, backoff time.Duration) error {
	if backoff < 0 {
		return fmt.Errorf("execution: node %s retry backoff must not be negative", n.NodeID)
	}
	if err := n.TransitionTo(NodeReady, now); err != nil {
		return err
	}
	n.AvailableAt = now.Add(backoff).UTC()
	return nil
}

// Cancel 将未终结的节点置为 CANCELLED。
func (n *NodeExecution) Cancel(now time.Time) error {
	if n.State.Terminal() {
		return fmt.Errorf("execution: node %s is already terminal in state %s", n.NodeID, n.State)
	}
	return n.TransitionTo(NodeCancelled, now)
}

// ResetTimeout 在恢复执行后重新开始计时；暂停期间不计入执行超时。
func (n *NodeExecution) ResetTimeout(now time.Time) error {
	if n.State != NodeRunning {
		return fmt.Errorf("execution: node %s is not running in state %s", n.NodeID, n.State)
	}
	if now.IsZero() {
		return fmt.Errorf("execution: timeout reset time must not be zero")
	}
	started := now.UTC()
	n.StartedAt = &started
	n.Revision++
	n.UpdatedAt = started
	return nil
}

// Clone 返回聚合副本。
func (n *NodeExecution) Clone() *NodeExecution {
	clone := *n
	clone.SandboxPolicy = n.SandboxPolicy.Clone()
	if n.StartedAt != nil {
		started := *n.StartedAt
		clone.StartedAt = &started
	}
	return &clone
}
