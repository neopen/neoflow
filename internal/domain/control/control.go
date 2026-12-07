// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package control 持久化控制命令的生命周期，作为 ACK/结果与审计的权威记录。
package control

import (
	"fmt"
	"strings"
	"time"
)

// Status 是控制命令的生命周期状态。
type Status string

// Status values describe the control command lifecycle.
const (
	StatusPending       Status = "PENDING"
	StatusAccepted      Status = "ACCEPTED"
	StatusRejected      Status = "REJECTED"
	StatusCompleted     Status = "COMPLETED"
	StatusFailed        Status = "FAILED"
	StatusNotApplicable Status = "NOT_APPLICABLE"
	StatusExpired       Status = "EXPIRED"
)

// Request 是一次控制命令的持久化状态。
type Request struct {
	ID              string
	TenantID        string
	WorkflowID      string
	RunID           string
	AssignmentID    string
	ExecutionID     string
	CommandType     string
	Status          Status
	FencingToken    int64
	RejectionCode   string
	ResultMessage   string
	RequestedAt     time.Time
	ApplyDeadlineAt *time.Time
	UpdatedAt       time.Time
	CompletedAt     *time.Time
	Revision        uint64
}

// NewParams 是创建控制请求的输入。
type NewParams struct {
	ID              string
	TenantID        string
	WorkflowID      string
	RunID           string
	AssignmentID    string
	ExecutionID     string
	CommandType     string
	FencingToken    int64
	RequestedAt     time.Time
	ApplyDeadlineAt *time.Time
}

// New 创建处于 PENDING 的控制请求。
func New(params NewParams) (*Request, error) {
	values := []string{params.ID, params.TenantID, params.WorkflowID, params.RunID, params.CommandType}
	for _, value := range values {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("control: id, tenant, workflow, run and command type must not be empty")
		}
	}
	if params.FencingToken <= 0 {
		return nil, fmt.Errorf("control: fencing token must be positive")
	}
	if params.RequestedAt.IsZero() {
		return nil, fmt.Errorf("control: requested time must not be zero")
	}
	now := params.RequestedAt.UTC()
	var deadline *time.Time
	if params.ApplyDeadlineAt != nil {
		value := params.ApplyDeadlineAt.UTC()
		if !value.After(now) {
			return nil, fmt.Errorf("control: apply deadline must be after requested time")
		}
		deadline = &value
	}
	return &Request{
		ID:              params.ID,
		TenantID:        params.TenantID,
		WorkflowID:      params.WorkflowID,
		RunID:           params.RunID,
		AssignmentID:    params.AssignmentID,
		ExecutionID:     params.ExecutionID,
		CommandType:     params.CommandType,
		Status:          StatusPending,
		FencingToken:    params.FencingToken,
		RequestedAt:     now,
		ApplyDeadlineAt: deadline,
		UpdatedAt:       now,
		Revision:        1,
	}, nil
}

// Accept 将 PENDING 控制请求确认为 ACCEPTED。
func (r *Request) Accept(now time.Time) error {
	if r.Status != StatusPending {
		return fmt.Errorf("control %s: cannot accept in status %s", r.ID, r.Status)
	}
	r.Status = StatusAccepted
	r.touch(now)
	return nil
}

// Reject 将 PENDING 控制请求置为 REJECTED。
func (r *Request) Reject(now time.Time, code, message string) error {
	if r.Status != StatusPending {
		return fmt.Errorf("control %s: cannot reject in status %s", r.ID, r.Status)
	}
	if strings.TrimSpace(code) == "" {
		return fmt.Errorf("control %s: rejection code must not be empty", r.ID)
	}
	r.Status = StatusRejected
	r.RejectionCode = code
	r.ResultMessage = message
	r.CompletedAt = timePtr(now)
	r.touch(now)
	return nil
}

// Complete 应用控制结果；resultStatus 为 COMPLETED/FAILED/NOT_APPLICABLE。
func (r *Request) Complete(now time.Time, resultStatus, message string) error {
	if r.Status != StatusPending && r.Status != StatusAccepted {
		return fmt.Errorf("control %s: cannot complete in status %s", r.ID, r.Status)
	}
	var next Status
	switch resultStatus {
	case "COMPLETED":
		next = StatusCompleted
	case "FAILED":
		next = StatusFailed
	case "NOT_APPLICABLE":
		next = StatusNotApplicable
	default:
		return fmt.Errorf("control %s: unknown result status %q", r.ID, resultStatus)
	}
	r.Status = next
	r.ResultMessage = message
	r.CompletedAt = timePtr(now)
	r.touch(now)
	return nil
}

// Expire 将未终结控制请求置为 EXPIRED。
func (r *Request) Expire(now time.Time) error {
	if r.Status != StatusPending && r.Status != StatusAccepted {
		return fmt.Errorf("control %s: cannot expire in status %s", r.ID, r.Status)
	}
	r.Status = StatusExpired
	r.CompletedAt = timePtr(now)
	r.touch(now)
	return nil
}

// Terminal 判断控制请求是否进入终态。
func (r *Request) Terminal() bool {
	switch r.Status {
	case StatusRejected, StatusCompleted, StatusFailed, StatusNotApplicable, StatusExpired:
		return true
	case StatusPending, StatusAccepted:
		return false
	default:
		return false
	}
}

func (r *Request) touch(now time.Time) {
	r.UpdatedAt = now.UTC()
	r.Revision++
}

func timePtr(value time.Time) *time.Time {
	utc := value.UTC()
	return &utc
}

// Clone 返回聚合副本。
func (r *Request) Clone() *Request {
	cloned := *r
	if r.ApplyDeadlineAt != nil {
		deadline := *r.ApplyDeadlineAt
		cloned.ApplyDeadlineAt = &deadline
	}
	if r.CompletedAt != nil {
		completed := *r.CompletedAt
		cloned.CompletedAt = &completed
	}
	return &cloned
}
