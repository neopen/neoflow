// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package recovery 定义检查点引用与恢复审计记录。
package recovery

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"
)

// CheckpointStatus 是检查点引用的生命周期状态。
type CheckpointStatus string

// 检查点生命周期状态。
const (
	CheckpointActive     CheckpointStatus = "ACTIVE"
	CheckpointSuperseded CheckpointStatus = "SUPERSEDED"
	CheckpointExpired    CheckpointStatus = "EXPIRED"
)

// Checkpoint 是执行面持久化状态的受控引用，不承载检查点内容。
type Checkpoint struct {
	ID              string
	ExecutionID     string
	AssignmentID    string
	NodeExecutionID string
	RunID           string
	TenantID        string
	WorkflowID      string
	FencingToken    int64
	Sequence        int64
	StateVersion    int64
	Resource        json.RawMessage
	CreatedAt       time.Time
	ReceivedAt      time.Time
	Status          CheckpointStatus
	SupersededBy    string
	UpdatedAt       time.Time
}

// NewCheckpointParams 是注册检查点引用的输入。
type NewCheckpointParams struct {
	ID              string
	ExecutionID     string
	AssignmentID    string
	NodeExecutionID string
	RunID           string
	TenantID        string
	WorkflowID      string
	FencingToken    int64
	Sequence        int64
	StateVersion    int64
	Resource        json.RawMessage
	CreatedAt       time.Time
	ReceivedAt      time.Time
}

// NewCheckpoint 校验引用关联、代际与单调序号。
func NewCheckpoint(params NewCheckpointParams) (*Checkpoint, error) {
	values := map[string]string{
		"checkpoint id":     params.ID,
		"execution id":      params.ExecutionID,
		"assignment id":     params.AssignmentID,
		"node execution id": params.NodeExecutionID,
		"run id":            params.RunID,
		"tenant id":         params.TenantID,
		"workflow id":       params.WorkflowID,
	}
	for name, value := range values {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("recovery: %s must not be empty", name)
		}
	}
	if params.FencingToken <= 0 {
		return nil, fmt.Errorf("recovery: fencing token must be positive")
	}
	if params.Sequence <= 0 {
		return nil, fmt.Errorf("recovery: checkpoint sequence must be positive")
	}
	if params.StateVersion < 0 {
		return nil, fmt.Errorf("recovery: state version must not be negative")
	}
	if params.CreatedAt.IsZero() || params.ReceivedAt.IsZero() {
		return nil, fmt.Errorf("recovery: created and received times must not be zero")
	}
	resource, err := normalizeResource(params.Resource)
	if err != nil {
		return nil, err
	}
	return &Checkpoint{
		ID:              strings.TrimSpace(params.ID),
		ExecutionID:     strings.TrimSpace(params.ExecutionID),
		AssignmentID:    strings.TrimSpace(params.AssignmentID),
		NodeExecutionID: strings.TrimSpace(params.NodeExecutionID),
		RunID:           strings.TrimSpace(params.RunID),
		TenantID:        strings.TrimSpace(params.TenantID),
		WorkflowID:      strings.TrimSpace(params.WorkflowID),
		FencingToken:    params.FencingToken,
		Sequence:        params.Sequence,
		StateVersion:    params.StateVersion,
		Resource:        resource,
		CreatedAt:       params.CreatedAt.UTC(),
		ReceivedAt:      params.ReceivedAt.UTC(),
		Status:          CheckpointActive,
		UpdatedAt:       params.ReceivedAt.UTC(),
	}, nil
}

// SameReport 判断重复上报是否与已保存检查点一致。
func (c *Checkpoint) SameReport(executionID, assignmentID string, fencingToken, sequence, stateVersion int64, resource json.RawMessage) bool {
	if c.ExecutionID != executionID || c.AssignmentID != assignmentID ||
		c.FencingToken != fencingToken || c.Sequence != sequence || c.StateVersion != stateVersion {
		return false
	}
	return sameJSON(c.Resource, resource)
}

// Supersede 将当前检查点标记为被更新的检查点取代。
func (c *Checkpoint) Supersede(supersededBy string, now time.Time) error {
	if c.Status != CheckpointActive {
		return fmt.Errorf("recovery: checkpoint %s cannot be superseded in status %s", c.ID, c.Status)
	}
	if strings.TrimSpace(supersededBy) == "" {
		return fmt.Errorf("recovery: superseded_by must not be empty")
	}
	if now.IsZero() {
		return fmt.Errorf("recovery: supersede time must not be zero")
	}
	c.Status = CheckpointSuperseded
	c.SupersededBy = strings.TrimSpace(supersededBy)
	c.UpdatedAt = now.UTC()
	return nil
}

// Expire 将当前检查点标记为过期，终态运行不再用于恢复。
func (c *Checkpoint) Expire(now time.Time) error {
	if c.Status != CheckpointActive {
		return fmt.Errorf("recovery: checkpoint %s cannot expire in status %s", c.ID, c.Status)
	}
	if now.IsZero() {
		return fmt.Errorf("recovery: expire time must not be zero")
	}
	c.Status = CheckpointExpired
	c.UpdatedAt = now.UTC()
	return nil
}

// Clone 返回聚合副本。
func (c *Checkpoint) Clone() *Checkpoint {
	clone := *c
	clone.Resource = append(json.RawMessage(nil), c.Resource...)
	return &clone
}

func normalizeResource(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 || !json.Valid(raw) {
		return nil, fmt.Errorf("recovery: checkpoint resource must be valid JSON")
	}
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return nil, fmt.Errorf("recovery: checkpoint resource must be a JSON object")
	}
	return append(json.RawMessage(nil), raw...), nil
}

func sameJSON(left, right json.RawMessage) bool {
	var leftValue any
	if err := json.Unmarshal(left, &leftValue); err != nil {
		return false
	}
	var rightValue any
	if err := json.Unmarshal(right, &rightValue); err != nil {
		return false
	}
	return reflect.DeepEqual(leftValue, rightValue)
}
