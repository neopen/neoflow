// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package workflowapp

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/neopen/neoflow/internal/domain/assignment"
)

type controlTarget struct {
	SubjectType      string `json:"subject_type"`
	SubjectID        string `json:"subject_id"`
	WorkflowID       string `json:"workflow_id,omitempty"`
	WorkflowRunID    string `json:"workflow_run_id,omitempty"`
	NodeID           string `json:"node_id,omitempty"`
	TaskID           string `json:"task_id,omitempty"`
	ExecutionID      string `json:"execution_id,omitempty"`
	WorkerID         string `json:"worker_id,omitempty"`
	WorkerInstanceID string `json:"worker_instance_id,omitempty"`
}

type controlRequestDocument struct {
	ControlID       string         `json:"control_id"`
	ContractVersion string         `json:"contract_version"`
	CommandType     string         `json:"command_type"`
	Target          controlTarget  `json:"target"`
	AssignmentID    string         `json:"assignment_id"`
	FencingToken    int64          `json:"fencing_token"`
	Reason          string         `json:"reason,omitempty"`
	RequestedAt     time.Time      `json:"requested_at"`
	ApplyDeadlineAt time.Time      `json:"apply_deadline_at"`
	IdempotencyKey  string         `json:"idempotency_key"`
	Parameters      map[string]any `json:"parameters,omitempty"`
}

func (s *Service) newControlRequest(record *assignment.Assignment, command string, now, deadline time.Time) (string, json.RawMessage, error) {
	controlID, err := s.ids.New()
	if err != nil {
		return "", nil, fmt.Errorf("generate control id: %w", err)
	}
	document := controlRequestDocument{
		ControlID:       controlID,
		ContractVersion: s.contractVersion,
		CommandType:     command,
		Target: controlTarget{
			SubjectType:      "EXECUTION",
			SubjectID:        record.ExecutionID,
			WorkflowID:       record.WorkflowID,
			WorkflowRunID:    record.RunID,
			NodeID:           record.NodeID,
			TaskID:           record.TaskID,
			ExecutionID:      record.ExecutionID,
			WorkerID:         record.WorkerID,
			WorkerInstanceID: record.WorkerInstanceID,
		},
		AssignmentID:    record.ID,
		FencingToken:    record.FencingToken,
		Reason:          "workflow run " + strings.ToLower(command),
		RequestedAt:     now.UTC(),
		ApplyDeadlineAt: deadline.UTC(),
		IdempotencyKey:  fmt.Sprintf("%s:%s:%s", strings.ToLower(command), record.RunID, record.ID),
	}
	payload, err := json.Marshal(document)
	if err != nil {
		return "", nil, fmt.Errorf("encode control request: %w", err)
	}
	return controlID, payload, nil
}
