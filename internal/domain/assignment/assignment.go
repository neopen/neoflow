// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package assignment 定义执行授权、租约与代际令牌。
package assignment

import (
	"fmt"
	"strings"
	"time"

	"github.com/neopen/neoflow/internal/domain/sandbox"
)

// Status 是授权在控制面内的生命周期状态。
type Status string

// 授权状态；ACCEPTED/REJECTED 与契约确认一致。
const (
	StatusPending   Status = "PENDING"
	StatusAccepted  Status = "ACCEPTED"
	StatusRejected  Status = "REJECTED"
	StatusExpired   Status = "EXPIRED"
	StatusRevoked   Status = "REVOKED"
	StatusCompleted Status = "COMPLETED"
)

// LeaseStatus 是租约状态，取值与 Shared Contracts 一致。
type LeaseStatus string

// 租约状态。
const (
	LeaseActive  LeaseStatus = "ACTIVE"
	LeaseExpired LeaseStatus = "EXPIRED"
	LeaseRevoked LeaseStatus = "REVOKED"
)

// Lease 绑定授权与乐观代际，所有权失效后不得再产生有效结果。
type Lease struct {
	ID           string
	FencingToken int64
	Status       LeaseStatus
	IssuedAt     time.Time
	ExpiresAt    time.Time
	RenewCount   int
}

// Assignment 是一次节点执行的授权记录。
type Assignment struct {
	ID                string
	TenantID          string
	WorkflowID        string
	RunID             string
	NodeExecutionID   string
	NodeID            string
	TaskID            string
	ExecutionID       string
	AgentID           string
	AgentVersion      string
	ExecutionTrust    sandbox.TrustLevel
	SandboxPolicy     *sandbox.Policy
	WorkerID          string
	WorkerInstanceID  string
	NeoTaskInstanceID string
	Status            Status
	Attempt           int
	FencingToken      int64
	DispatchedAt      time.Time
	AcceptDeadlineAt  time.Time
	Lease             Lease
	Revision          uint64
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// NewParams 是创建授权的输入。
type NewParams struct {
	ID                string
	TenantID          string
	WorkflowID        string
	RunID             string
	NodeExecutionID   string
	NodeID            string
	TaskID            string
	ExecutionID       string
	AgentID           string
	AgentVersion      string
	ExecutionTrust    sandbox.TrustLevel
	SandboxPolicy     *sandbox.Policy
	WorkerID          string
	WorkerInstanceID  string
	NeoTaskInstanceID string
	Attempt           int
	FencingToken      int64
	LeaseID           string
	DispatchedAt      time.Time
	AcceptDeadlineAt  time.Time
	LeaseExpiresAt    time.Time
}

// New 创建 PENDING 授权与 ACTIVE 租约；接受截止必须早于租约到期。
func New(params NewParams) (*Assignment, error) {
	required := map[string]string{
		"assignment id":       params.ID,
		"tenant id":           params.TenantID,
		"workflow id":         params.WorkflowID,
		"run id":              params.RunID,
		"node execution id":   params.NodeExecutionID,
		"node id":             params.NodeID,
		"task id":             params.TaskID,
		"execution id":        params.ExecutionID,
		"agent id":            params.AgentID,
		"agent version":       params.AgentVersion,
		"worker id":           params.WorkerID,
		"worker instance id":  params.WorkerInstanceID,
		"neotask instance id": params.NeoTaskInstanceID,
		"lease id":            params.LeaseID,
	}
	for name, value := range required {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("assignment: %s must not be empty", name)
		}
	}
	if params.Attempt <= 0 {
		return nil, fmt.Errorf("assignment: attempt must be positive")
	}
	if params.FencingToken <= 0 {
		return nil, fmt.Errorf("assignment: fencing token must be positive")
	}
	if params.DispatchedAt.IsZero() || params.AcceptDeadlineAt.IsZero() || params.LeaseExpiresAt.IsZero() {
		return nil, fmt.Errorf("assignment: dispatch and lease times must not be zero")
	}
	if err := sandbox.ValidateTrust(params.ExecutionTrust, params.SandboxPolicy); err != nil {
		return nil, fmt.Errorf("assignment: %w", err)
	}
	dispatched := params.DispatchedAt.UTC()
	accept := params.AcceptDeadlineAt.UTC()
	expires := params.LeaseExpiresAt.UTC()
	if !accept.After(dispatched) {
		return nil, fmt.Errorf("assignment: accept deadline must be after dispatch")
	}
	if !expires.After(accept) {
		return nil, fmt.Errorf("assignment: lease expiry must be after accept deadline")
	}

	return &Assignment{
		ID:                strings.TrimSpace(params.ID),
		TenantID:          strings.TrimSpace(params.TenantID),
		WorkflowID:        strings.TrimSpace(params.WorkflowID),
		RunID:             strings.TrimSpace(params.RunID),
		NodeExecutionID:   strings.TrimSpace(params.NodeExecutionID),
		NodeID:            strings.TrimSpace(params.NodeID),
		TaskID:            strings.TrimSpace(params.TaskID),
		ExecutionID:       strings.TrimSpace(params.ExecutionID),
		AgentID:           strings.TrimSpace(params.AgentID),
		AgentVersion:      strings.TrimSpace(params.AgentVersion),
		ExecutionTrust:    params.ExecutionTrust,
		SandboxPolicy:     params.SandboxPolicy.Clone(),
		WorkerID:          strings.TrimSpace(params.WorkerID),
		WorkerInstanceID:  strings.TrimSpace(params.WorkerInstanceID),
		NeoTaskInstanceID: strings.TrimSpace(params.NeoTaskInstanceID),
		Status:            StatusPending,
		Attempt:           params.Attempt,
		FencingToken:      params.FencingToken,
		DispatchedAt:      dispatched,
		AcceptDeadlineAt:  accept,
		Lease: Lease{
			ID:           strings.TrimSpace(params.LeaseID),
			FencingToken: params.FencingToken,
			Status:       LeaseActive,
			IssuedAt:     dispatched,
			ExpiresAt:    expires,
		},
		Revision:  1,
		CreatedAt: dispatched,
		UpdatedAt: dispatched,
	}, nil
}

// Accept 将 PENDING 授权确认为 ACCEPTED。
func (a *Assignment) Accept(now time.Time) error {
	return a.transition(StatusAccepted, now)
}

// Reject 将 PENDING 授权确认为 REJECTED。
func (a *Assignment) Reject(now time.Time) error {
	return a.transition(StatusRejected, now)
}

// Revoke 撤销仍有效的授权与租约。
func (a *Assignment) Revoke(now time.Time) error {
	if a.Status != StatusPending && a.Status != StatusAccepted {
		return fmt.Errorf("assignment %s: cannot revoke in status %s", a.ID, a.Status)
	}
	a.Status = StatusRevoked
	a.Lease.Status = LeaseRevoked
	a.touch(now)
	return nil
}

// Complete 结束已确认的授权并释放租约。
func (a *Assignment) Complete(now time.Time) error {
	if a.Status != StatusAccepted {
		return fmt.Errorf("assignment %s: cannot complete in status %s", a.ID, a.Status)
	}
	a.Status = StatusCompleted
	a.Lease.Status = LeaseExpired
	a.touch(now)
	return nil
}

// Expire 在截止后把未确认授权置为 EXPIRED。
func (a *Assignment) Expire(now time.Time) error {
	if a.Status != StatusPending {
		return fmt.Errorf("assignment %s: cannot expire in status %s", a.ID, a.Status)
	}
	a.Status = StatusExpired
	a.Lease.Status = LeaseExpired
	a.touch(now)
	return nil
}

// ExpireLease 在租约到期后把已接受授权置为 EXPIRED。
func (a *Assignment) ExpireLease(now time.Time) error {
	if a.Status != StatusAccepted {
		return fmt.Errorf("assignment %s: cannot expire lease in status %s", a.ID, a.Status)
	}
	a.Status = StatusExpired
	a.Lease.Status = LeaseExpired
	a.touch(now)
	return nil
}

// RenewLease 延长仍有效的租约并递增续期计数。
func (a *Assignment) RenewLease(expiresAt, now time.Time) error {
	if a.Status != StatusAccepted {
		return fmt.Errorf("assignment %s: cannot renew lease in status %s", a.ID, a.Status)
	}
	if a.Lease.Status != LeaseActive {
		return fmt.Errorf("assignment %s: cannot renew lease in status %s", a.ID, a.Lease.Status)
	}
	if expiresAt.IsZero() || now.IsZero() {
		return fmt.Errorf("assignment %s: renewal times must not be zero", a.ID)
	}
	if !expiresAt.After(a.Lease.ExpiresAt) {
		return fmt.Errorf("assignment %s: renewed expiry must extend the lease", a.ID)
	}
	a.Lease.ExpiresAt = expiresAt.UTC()
	a.Lease.RenewCount++
	a.touch(now)
	return nil
}

func (a *Assignment) transition(next Status, now time.Time) error {
	if a.Status != StatusPending {
		return fmt.Errorf("assignment %s: cannot transition from %s to %s", a.ID, a.Status, next)
	}
	a.Status = next
	a.touch(now)
	return nil
}

func (a *Assignment) touch(now time.Time) {
	if now.IsZero() {
		return
	}
	a.Revision++
	a.UpdatedAt = now.UTC()
}

// Active 判断授权是否仍占用执行权。
func (a *Assignment) Active() bool {
	return a.Status == StatusPending || a.Status == StatusAccepted
}

// Clone 返回聚合副本。
func (a *Assignment) Clone() *Assignment {
	clone := *a
	clone.SandboxPolicy = a.SandboxPolicy.Clone()
	return &clone
}
