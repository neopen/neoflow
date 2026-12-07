// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package registry 定义 NeoTask 运行时实例的注册与心跳状态。
package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/neopen/neoflow/internal/domain/sandbox"
)

var (
	// ErrRegistrationConflict 表示同一 registration_id 对应了不同注册内容。
	ErrRegistrationConflict = errors.New("registry: registration conflict")
	// ErrRegistrationExpired 表示注册已过期。
	ErrRegistrationExpired = errors.New("registry: registration expired")
	// ErrSubjectMismatch 表示心跳主题与实例标识不一致。
	ErrSubjectMismatch = errors.New("registry: heartbeat subject mismatch")
)

// Status 是 NeoTask 上报的 Worker 运行状态。
type Status string

// Worker 运行状态，取值与 Shared Contracts 一致。
const (
	StatusStarting    Status = "STARTING"
	StatusReady       Status = "READY"
	StatusBusy        Status = "BUSY"
	StatusDraining    Status = "DRAINING"
	StatusUnavailable Status = "UNAVAILABLE"
	StatusStopped     Status = "STOPPED"
)

const maxVersionLength = 64

// WorkerInstance 是 NeoTask 运行时实例的聚合根。
type WorkerInstance struct {
	WorkerInstanceID     string
	NeoTaskInstanceID    string
	WorkerID             string
	RuntimeVersion       string
	RegistrationID       string
	RegistrationHash     string
	Status               Status
	Sequence             uint64
	ActiveExecutionCount int
	QueuedExecutionCount int
	Advertisements       json.RawMessage
	SandboxSupport       json.RawMessage
	RegisteredAt         time.Time
	LastHeartbeatAt      time.Time
	ExpiresAt            time.Time
	Revision             uint64
	CreatedAt            time.Time
	UpdatedAt            time.Time
}

// RegisterParams 是首次注册的输入参数。
type RegisterParams struct {
	WorkerInstanceID  string
	NeoTaskInstanceID string
	WorkerID          string
	RuntimeVersion    string
	RegistrationID    string
	RegistrationHash  string
	Advertisements    json.RawMessage
	SandboxSupport    json.RawMessage
	RegisteredAt      time.Time
	ExpiresAt         time.Time
	Now               time.Time
}

// Register 校验注册字段并创建 STARTING 状态的实例。
func Register(params RegisterParams) (*WorkerInstance, error) {
	if err := validateIdentity(params.WorkerInstanceID, params.NeoTaskInstanceID, params.WorkerID, params.RegistrationID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(params.RuntimeVersion) == "" {
		return nil, fmt.Errorf("registry: runtime version must not be empty")
	}
	if utf8.RuneCountInString(params.RuntimeVersion) > maxVersionLength {
		return nil, fmt.Errorf("registry: runtime version must not exceed %d characters", maxVersionLength)
	}
	if params.RegisteredAt.IsZero() || params.Now.IsZero() {
		return nil, fmt.Errorf("registry: registration time must not be zero")
	}
	if len(params.Advertisements) == 0 {
		return nil, fmt.Errorf("registry: advertisements must not be empty")
	}
	if _, err := sandbox.DecodeSupport(params.SandboxSupport); err != nil {
		return nil, err
	}

	now := params.Now.UTC()
	return &WorkerInstance{
		WorkerInstanceID:  strings.TrimSpace(params.WorkerInstanceID),
		NeoTaskInstanceID: strings.TrimSpace(params.NeoTaskInstanceID),
		WorkerID:          strings.TrimSpace(params.WorkerID),
		RuntimeVersion:    strings.TrimSpace(params.RuntimeVersion),
		RegistrationID:    strings.TrimSpace(params.RegistrationID),
		RegistrationHash:  params.RegistrationHash,
		Status:            StatusStarting,
		Advertisements:    append(json.RawMessage(nil), params.Advertisements...),
		SandboxSupport:    append(json.RawMessage(nil), params.SandboxSupport...),
		RegisteredAt:      params.RegisteredAt.UTC(),
		ExpiresAt:         params.ExpiresAt.UTC(),
		Revision:          1,
		CreatedAt:         now,
		UpdatedAt:         now,
	}, nil
}

// ReRegister 以新的注册请求覆盖实例元数据，并重置心跳序号。
func (w *WorkerInstance) ReRegister(params RegisterParams) error {
	if err := validateIdentity(params.WorkerInstanceID, params.NeoTaskInstanceID, params.WorkerID, params.RegistrationID); err != nil {
		return err
	}
	if params.Now.IsZero() || params.RegisteredAt.IsZero() {
		return fmt.Errorf("registry: registration time must not be zero")
	}
	if strings.TrimSpace(params.RuntimeVersion) == "" {
		return fmt.Errorf("registry: runtime version must not be empty")
	}
	if utf8.RuneCountInString(params.RuntimeVersion) > maxVersionLength {
		return fmt.Errorf("registry: runtime version must not exceed %d characters", maxVersionLength)
	}
	if len(params.Advertisements) == 0 {
		return fmt.Errorf("registry: advertisements must not be empty")
	}
	if _, err := sandbox.DecodeSupport(params.SandboxSupport); err != nil {
		return err
	}
	if params.WorkerInstanceID != w.WorkerInstanceID {
		return ErrRegistrationConflict
	}
	w.NeoTaskInstanceID = strings.TrimSpace(params.NeoTaskInstanceID)
	w.WorkerID = strings.TrimSpace(params.WorkerID)
	w.RuntimeVersion = strings.TrimSpace(params.RuntimeVersion)
	w.RegistrationID = strings.TrimSpace(params.RegistrationID)
	w.RegistrationHash = params.RegistrationHash
	w.Status = StatusStarting
	w.Sequence = 0
	w.Advertisements = append(json.RawMessage(nil), params.Advertisements...)
	w.SandboxSupport = append(json.RawMessage(nil), params.SandboxSupport...)
	w.RegisteredAt = params.RegisteredAt.UTC()
	w.ExpiresAt = params.ExpiresAt.UTC()
	w.Revision++
	w.UpdatedAt = params.Now.UTC()
	return nil
}

// HeartbeatLoad 是心跳携带的执行负载；nil 表示本次未上报该维度。
type HeartbeatLoad struct {
	ActiveExecutionCount *int
	QueuedExecutionCount *int
}

// ApplyHeartbeat 在当前注册有效时推进心跳；旧序号被丢弃，不视为错误。
// 返回值表示是否实际更新了实例状态。
func (w *WorkerInstance) ApplyHeartbeat(
	subjectID string,
	sequence uint64,
	status Status,
	load HeartbeatLoad,
	sentAt time.Time,
	now time.Time,
) (bool, error) {
	if strings.TrimSpace(subjectID) != w.WorkerInstanceID {
		return false, ErrSubjectMismatch
	}
	if !w.ExpiresAt.IsZero() && now.After(w.ExpiresAt) {
		return false, ErrRegistrationExpired
	}
	if sequence <= w.Sequence {
		return false, nil
	}
	if status != "" && !status.Valid() {
		return false, fmt.Errorf("registry: unknown worker status %q", status)
	}
	if sentAt.IsZero() || now.IsZero() {
		return false, fmt.Errorf("registry: heartbeat time must not be zero")
	}
	if load.ActiveExecutionCount != nil && *load.ActiveExecutionCount < 0 {
		return false, fmt.Errorf("registry: active execution count must not be negative")
	}
	if load.QueuedExecutionCount != nil && *load.QueuedExecutionCount < 0 {
		return false, fmt.Errorf("registry: queued execution count must not be negative")
	}

	if status != "" {
		w.Status = status
	}
	if load.ActiveExecutionCount != nil {
		w.ActiveExecutionCount = *load.ActiveExecutionCount
	}
	if load.QueuedExecutionCount != nil {
		w.QueuedExecutionCount = *load.QueuedExecutionCount
	}
	w.Sequence = sequence
	w.LastHeartbeatAt = sentAt.UTC()
	w.Revision++
	w.UpdatedAt = now.UTC()
	return true, nil
}

// MarkUnavailable 在注册过期后把实例标记为不可用，停止新派发；重新注册或心跳可恢复。
func (w *WorkerInstance) MarkUnavailable(now time.Time) error {
	if now.IsZero() {
		return fmt.Errorf("registry: unavailable time must not be zero")
	}
	if w.Status == StatusStopped || w.Status == StatusUnavailable {
		return nil
	}
	if w.ExpiresAt.IsZero() || w.ExpiresAt.After(now) {
		return fmt.Errorf("registry: worker %s registration has not expired", w.WorkerInstanceID)
	}
	w.Status = StatusUnavailable
	w.Revision++
	w.UpdatedAt = now.UTC()
	return nil
}

// Valid 判断状态是否属于契约枚举。
func (s Status) Valid() bool {
	switch s {
	case StatusStarting, StatusReady, StatusBusy, StatusDraining, StatusUnavailable, StatusStopped:
		return true
	default:
		return false
	}
}

// Clone 返回实例副本，避免仓储返回后绕过乐观锁修改。
func (w *WorkerInstance) Clone() *WorkerInstance {
	clone := *w
	clone.Advertisements = append(json.RawMessage(nil), w.Advertisements...)
	clone.SandboxSupport = append(json.RawMessage(nil), w.SandboxSupport...)
	return &clone
}

func validateIdentity(workerInstanceID, neotaskInstanceID, workerID, registrationID string) error {
	switch {
	case strings.TrimSpace(workerInstanceID) == "":
		return fmt.Errorf("registry: worker instance id must not be empty")
	case strings.TrimSpace(neotaskInstanceID) == "":
		return fmt.Errorf("registry: neotask instance id must not be empty")
	case strings.TrimSpace(workerID) == "":
		return fmt.Errorf("registry: worker id must not be empty")
	case strings.TrimSpace(registrationID) == "":
		return fmt.Errorf("registry: registration id must not be empty")
	}
	return nil
}
