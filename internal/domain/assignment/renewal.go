// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package assignment

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// RenewalStatus 是租约续期请求的处理结果。
type RenewalStatus string

// 续期结果。
const (
	RenewalAccepted RenewalStatus = "ACCEPTED"
	RenewalRejected RenewalStatus = "REJECTED"
)

// Renewal 是一次租约续期请求的幂等记录与响应。
type Renewal struct {
	RenewalID          string
	AssignmentID       string
	LeaseID            string
	FencingToken       int64
	WorkerInstanceID   string
	RequestedAt        time.Time
	RequestedExpiresAt time.Time
	ApprovedExpiresAt  time.Time
	RenewCount         int
	Status             RenewalStatus
	Response           json.RawMessage
	CreatedAt          time.Time
}

// NewRenewalParams 是创建续期记录的输入。
type NewRenewalParams struct {
	RenewalID          string
	AssignmentID       string
	LeaseID            string
	FencingToken       int64
	WorkerInstanceID   string
	RequestedAt        time.Time
	RequestedExpiresAt time.Time
	ApprovedExpiresAt  time.Time
	RenewCount         int
	Status             RenewalStatus
	Response           json.RawMessage
	CreatedAt          time.Time
}

// NewRenewal 校验续期记录并复制响应载荷。
func NewRenewal(params NewRenewalParams) (*Renewal, error) {
	values := map[string]string{
		"renewal id":    params.RenewalID,
		"assignment id": params.AssignmentID,
		"lease id":      params.LeaseID,
	}
	for name, value := range values {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("assignment: %s must not be empty", name)
		}
	}
	if params.FencingToken <= 0 {
		return nil, fmt.Errorf("assignment: renewal fencing token must be positive")
	}
	if params.RequestedAt.IsZero() || params.RequestedExpiresAt.IsZero() || params.CreatedAt.IsZero() {
		return nil, fmt.Errorf("assignment: renewal times must not be zero")
	}
	if params.RenewCount < 0 {
		return nil, fmt.Errorf("assignment: renewal count must not be negative")
	}
	if params.Status != RenewalAccepted && params.Status != RenewalRejected {
		return nil, fmt.Errorf("assignment: invalid renewal status %q", params.Status)
	}
	if len(params.Response) == 0 || !json.Valid(params.Response) {
		return nil, fmt.Errorf("assignment: renewal response must be valid JSON")
	}
	return &Renewal{
		RenewalID:          strings.TrimSpace(params.RenewalID),
		AssignmentID:       strings.TrimSpace(params.AssignmentID),
		LeaseID:            strings.TrimSpace(params.LeaseID),
		FencingToken:       params.FencingToken,
		WorkerInstanceID:   strings.TrimSpace(params.WorkerInstanceID),
		RequestedAt:        params.RequestedAt.UTC(),
		RequestedExpiresAt: params.RequestedExpiresAt.UTC(),
		ApprovedExpiresAt:  params.ApprovedExpiresAt.UTC(),
		RenewCount:         params.RenewCount,
		Status:             params.Status,
		Response:           append(json.RawMessage(nil), params.Response...),
		CreatedAt:          params.CreatedAt.UTC(),
	}, nil
}

// Clone 返回续期记录副本。
func (r *Renewal) Clone() *Renewal {
	clone := *r
	clone.Response = append(json.RawMessage(nil), r.Response...)
	return &clone
}
