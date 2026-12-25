// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package recovery

import (
	"fmt"
	"strings"
	"time"

	"github.com/neopen/neoflow/internal/domain/registry"
)

// RecordStatus 是恢复过程的审计状态，取值与 Shared Contracts 一致。
type RecordStatus string

// 恢复记录状态。
const (
	RecordPlanned    RecordStatus = "PLANNED"
	RecordInProgress RecordStatus = "IN_PROGRESS"
	RecordCompleted  RecordStatus = "COMPLETED"
	RecordFailed     RecordStatus = "FAILED"
	RecordAborted    RecordStatus = "ABORTED"
)

// Decision 是控制面对恢复请求的最终决策。
type Decision string

// 恢复决策；RETRY/REQUEUE 必须携带新授权代际。
const (
	DecisionRetry   Decision = "RETRY"
	DecisionRequeue Decision = "REQUEUE"
	DecisionFail    Decision = "FAIL"
	DecisionManual  Decision = "MANUAL"
	DecisionAbort   Decision = "ABORT"
)

// Record 是一次恢复决策及其授权代际变化的审计记录。
type Record struct {
	ID                   string
	RequestID            string
	DecisionID           string
	TenantID             string
	WorkflowID           string
	RunID                string
	ExecutionID          string
	NodeExecutionID      string
	AssignmentID         string
	WorkerInstanceID     string
	Reason               string
	Message              string
	CheckpointID         string
	Decision             Decision
	Status               RecordStatus
	ReplaySafety         registry.ReplaySafety
	PreviousFencingToken int64
	NewAssignmentID      string
	NewFencingToken      int64
	CreatedAt            time.Time
	DecidedAt            *time.Time
	CompletedAt          *time.Time
	Revision             uint64
}

// NewRecordParams 是创建恢复记录的输入。
type NewRecordParams struct {
	ID                   string
	RequestID            string
	DecisionID           string
	TenantID             string
	WorkflowID           string
	RunID                string
	ExecutionID          string
	NodeExecutionID      string
	AssignmentID         string
	WorkerInstanceID     string
	Reason               string
	Message              string
	CheckpointID         string
	Decision             Decision
	Status               RecordStatus
	ReplaySafety         registry.ReplaySafety
	PreviousFencingToken int64
	NewAssignmentID      string
	NewFencingToken      int64
	CreatedAt            time.Time
	DecidedAt            *time.Time
	CompletedAt          *time.Time
}

// NewRecord 校验恢复决策的必填关联与完成条件。
func NewRecord(params NewRecordParams) (*Record, error) {
	required := map[string]string{
		"recovery id":       params.ID,
		"request id":        params.RequestID,
		"decision id":       params.DecisionID,
		"tenant id":         params.TenantID,
		"workflow id":       params.WorkflowID,
		"run id":            params.RunID,
		"execution id":      params.ExecutionID,
		"node execution id": params.NodeExecutionID,
		"assignment id":     params.AssignmentID,
		"reason":            params.Reason,
	}
	for name, value := range required {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("recovery: %s must not be empty", name)
		}
	}
	if params.PreviousFencingToken <= 0 {
		return nil, fmt.Errorf("recovery: previous fencing token must be positive")
	}
	if params.CreatedAt.IsZero() {
		return nil, fmt.Errorf("recovery: created time must not be zero")
	}
	if !validStatus(params.Status) {
		return nil, fmt.Errorf("recovery: invalid record status %q", params.Status)
	}
	if !validDecision(params.Decision) {
		return nil, fmt.Errorf("recovery: invalid decision %q", params.Decision)
	}
	if params.Status == RecordCompleted {
		if strings.TrimSpace(params.NewAssignmentID) == "" || params.NewFencingToken <= 0 || params.CompletedAt == nil {
			return nil, fmt.Errorf("recovery: completed record requires new assignment, fencing token and completion time")
		}
	}
	if params.NewFencingToken < 0 {
		return nil, fmt.Errorf("recovery: new fencing token must not be negative")
	}
	replaySafety := params.ReplaySafety
	if replaySafety == "" {
		replaySafety = registry.ReplayUnknown
	}
	if !replaySafety.Valid() {
		return nil, fmt.Errorf("recovery: invalid replay safety %q", params.ReplaySafety)
	}

	item := &Record{
		ID:                   strings.TrimSpace(params.ID),
		RequestID:            strings.TrimSpace(params.RequestID),
		DecisionID:           strings.TrimSpace(params.DecisionID),
		TenantID:             strings.TrimSpace(params.TenantID),
		WorkflowID:           strings.TrimSpace(params.WorkflowID),
		RunID:                strings.TrimSpace(params.RunID),
		ExecutionID:          strings.TrimSpace(params.ExecutionID),
		NodeExecutionID:      strings.TrimSpace(params.NodeExecutionID),
		AssignmentID:         strings.TrimSpace(params.AssignmentID),
		WorkerInstanceID:     strings.TrimSpace(params.WorkerInstanceID),
		Reason:               strings.TrimSpace(params.Reason),
		Message:              strings.TrimSpace(params.Message),
		CheckpointID:         strings.TrimSpace(params.CheckpointID),
		Decision:             params.Decision,
		Status:               params.Status,
		ReplaySafety:         replaySafety,
		PreviousFencingToken: params.PreviousFencingToken,
		NewAssignmentID:      strings.TrimSpace(params.NewAssignmentID),
		NewFencingToken:      params.NewFencingToken,
		CreatedAt:            params.CreatedAt.UTC(),
		Revision:             1,
	}
	item.DecidedAt = utcPtr(params.DecidedAt)
	item.CompletedAt = utcPtr(params.CompletedAt)
	return item, nil
}

// ResolveRetry 将未完成的人工恢复记录闭环为已重排，并记录新一代授权代际。
func (r *Record) ResolveRetry(newAssignmentID string, newFencingToken int64, now time.Time, note string) error {
	if err := r.ensureOpenManual(now); err != nil {
		return err
	}
	newAssignmentID = strings.TrimSpace(newAssignmentID)
	switch {
	case newAssignmentID == "":
		return fmt.Errorf("recovery: record %s requeue resolution requires a new assignment", r.ID)
	case newAssignmentID == r.AssignmentID:
		return fmt.Errorf("recovery: record %s requeue resolution requires a different assignment", r.ID)
	case newFencingToken <= r.PreviousFencingToken:
		return fmt.Errorf("recovery: record %s requeue resolution requires a newer fencing token than %d", r.ID, r.PreviousFencingToken)
	}
	r.NewAssignmentID = newAssignmentID
	r.NewFencingToken = newFencingToken
	r.Message = appendNote(r.Message, note)
	r.Status = RecordCompleted
	completed := now.UTC()
	r.CompletedAt = &completed
	r.Revision++
	return nil
}

// ResolveAbort 将未完成的人工恢复记录闭环为已中止。
func (r *Record) ResolveAbort(now time.Time, note string) error {
	if err := r.ensureOpenManual(now); err != nil {
		return err
	}
	r.Message = appendNote(r.Message, note)
	r.Status = RecordAborted
	completed := now.UTC()
	r.CompletedAt = &completed
	r.Revision++
	return nil
}

func (r *Record) ensureOpenManual(now time.Time) error {
	if now.IsZero() {
		return fmt.Errorf("recovery: resolution time must not be zero")
	}
	if r.Decision != DecisionManual {
		return fmt.Errorf("recovery: record %s is not a manual recovery", r.ID)
	}
	if r.Status != RecordInProgress {
		return fmt.Errorf("recovery: record %s is not open in status %s", r.ID, r.Status)
	}
	return nil
}

func appendNote(message, note string) string {
	note = strings.TrimSpace(note)
	switch {
	case note == "":
		return message
	case message == "":
		return note
	default:
		return message + "; " + note
	}
}

// Clone 返回审计记录副本。
func (r *Record) Clone() *Record {
	clone := *r
	clone.DecidedAt = utcPtr(r.DecidedAt)
	clone.CompletedAt = utcPtr(r.CompletedAt)
	return &clone
}

func validStatus(status RecordStatus) bool {
	switch status {
	case RecordPlanned, RecordInProgress, RecordCompleted, RecordFailed, RecordAborted:
		return true
	default:
		return false
	}
}

func validDecision(decision Decision) bool {
	switch decision {
	case DecisionRetry, DecisionRequeue, DecisionFail, DecisionManual, DecisionAbort:
		return true
	default:
		return false
	}
}

func utcPtr(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	utc := value.UTC()
	return &utc
}
