// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package schedulerapp

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/protocol"
)

type dispatchDocument struct {
	Assignment assignmentDocument `json:"assignment"`
	Task       taskDocument       `json:"task"`
}

type assignmentDocument struct {
	AssignmentID           string                  `json:"assignment_id"`
	ContractVersion        string                  `json:"contract_version"`
	WorkflowRunID          string                  `json:"workflow_run_id"`
	NodeID                 string                  `json:"node_id"`
	NodeExecutionID        string                  `json:"node_execution_id"`
	TaskID                 string                  `json:"task_id"`
	ExecutionID            string                  `json:"execution_id"`
	AgentID                string                  `json:"agent_id"`
	AgentVersion           string                  `json:"agent_version"`
	ExecutionTrust         sandbox.TrustLevel      `json:"execution_trust,omitempty"`
	SandboxPolicy          *sandbox.Policy         `json:"sandbox_policy,omitempty"`
	CapabilityRequirements []capabilityRequirement `json:"capability_requirements"`
	Target                 endpoint                `json:"target"`
	Lease                  leaseDocument           `json:"lease"`
	Priority               int                     `json:"priority"`
	Attempt                int                     `json:"attempt"`
	DispatchedAt           time.Time               `json:"dispatched_at"`
	AcceptDeadlineAt       time.Time               `json:"accept_deadline_at"`
}

type taskDocument struct {
	TaskID               string                   `json:"task_id"`
	ContractVersion      string                   `json:"contract_version"`
	TaskType             string                   `json:"task_type"`
	TaskOrigin           string                   `json:"task_origin"`
	WorkflowID           string                   `json:"workflow_id"`
	WorkflowRunID        string                   `json:"workflow_run_id"`
	NodeID               string                   `json:"node_id"`
	TaskInput            map[string]any           `json:"task_input"`
	RequiredCapabilities []capabilityRequirement  `json:"required_capabilities"`
	ExecutionTrust       sandbox.TrustLevel       `json:"execution_trust,omitempty"`
	SandboxPolicy        *sandbox.Policy          `json:"sandbox_policy,omitempty"`
	RecoveryContext      *recoveryContextDocument `json:"recovery_context,omitempty"`
	Priority             int                      `json:"priority"`
	TimeoutMS            int                      `json:"timeout_ms"`
	DispatchID           string                   `json:"dispatch_id"`
	IdempotencyKey       string                   `json:"idempotency_key"`
	CreatedAt            time.Time                `json:"created_at"`
	ExpiresAt            time.Time                `json:"expires_at"`
}

type recoveryContextDocument struct {
	CheckpointID string          `json:"checkpoint_id"`
	ExecutionID  string          `json:"execution_id"`
	AssignmentID string          `json:"assignment_id"`
	FencingToken int64           `json:"fencing_token"`
	Sequence     int64           `json:"sequence"`
	StateVersion int64           `json:"state_version"`
	Resource     json.RawMessage `json:"resource"`
	CreatedAt    time.Time       `json:"created_at"`
}

type capabilityRequirement struct {
	CapabilityType string `json:"capability_type"`
	Optional       bool   `json:"optional"`
}

type endpoint struct {
	WorkerID          string `json:"worker_id"`
	WorkerInstanceID  string `json:"worker_instance_id"`
	NeoTaskInstanceID string `json:"neotask_instance_id"`
}

type leaseDocument struct {
	LeaseID      string    `json:"lease_id"`
	AssignmentID string    `json:"assignment_id"`
	FencingToken int64     `json:"fencing_token"`
	LeaseStatus  string    `json:"lease_status"`
	Owner        endpoint  `json:"owner"`
	IssuedAt     time.Time `json:"issued_at"`
	ExpiresAt    time.Time `json:"expires_at"`
	RenewCount   int       `json:"renew_count"`
}

func buildDispatch(
	record *assignment.Assignment,
	node *execution.NodeExecution,
	run *execution.Run,
	checkpoint *recovery.Checkpoint,
	contractVersion string,
	taskTimeout time.Duration,
	now time.Time,
) (json.RawMessage, error) {
	capabilities := []capabilityRequirement{{CapabilityType: node.TaskType}}
	owner := endpoint{
		WorkerID:          record.WorkerID,
		WorkerInstanceID:  record.WorkerInstanceID,
		NeoTaskInstanceID: record.NeoTaskInstanceID,
	}
	document := dispatchDocument{
		Assignment: assignmentDocument{
			AssignmentID:           record.ID,
			ContractVersion:        contractVersion,
			WorkflowRunID:          record.RunID,
			NodeID:                 record.NodeID,
			NodeExecutionID:        record.NodeExecutionID,
			TaskID:                 record.TaskID,
			ExecutionID:            record.ExecutionID,
			AgentID:                record.AgentID,
			AgentVersion:           record.AgentVersion,
			ExecutionTrust:         record.ExecutionTrust,
			SandboxPolicy:          record.SandboxPolicy,
			CapabilityRequirements: capabilities,
			Target:                 owner,
			Lease: leaseDocument{
				LeaseID:      record.Lease.ID,
				AssignmentID: record.ID,
				FencingToken: record.Lease.FencingToken,
				LeaseStatus:  string(record.Lease.Status),
				Owner:        owner,
				IssuedAt:     record.Lease.IssuedAt,
				ExpiresAt:    record.Lease.ExpiresAt,
				RenewCount:   record.Lease.RenewCount,
			},
			Priority:         node.Priority,
			Attempt:          record.Attempt,
			DispatchedAt:     record.DispatchedAt,
			AcceptDeadlineAt: record.AcceptDeadlineAt,
		},
		Task: taskDocument{
			TaskID:               record.TaskID,
			ContractVersion:      contractVersion,
			TaskType:             node.TaskType,
			TaskOrigin:           protocol.TaskOriginNeoFlow,
			WorkflowID:           run.WorkflowID,
			WorkflowRunID:        run.ID,
			NodeID:               node.NodeID,
			TaskInput:            map[string]any{},
			RequiredCapabilities: capabilities,
			ExecutionTrust:       record.ExecutionTrust,
			SandboxPolicy:        record.SandboxPolicy,
			RecoveryContext:      buildRecoveryContext(checkpoint),
			Priority:             node.Priority,
			TimeoutMS:            int(taskTimeout / time.Millisecond),
			DispatchID:           record.ID,
			IdempotencyKey:       run.ID + ":" + node.NodeID + ":" + fmt.Sprint(record.Attempt),
			CreatedAt:            now,
			ExpiresAt:            record.Lease.ExpiresAt,
		},
	}
	payload, err := json.Marshal(document)
	if err != nil {
		return nil, fmt.Errorf("encode assignment dispatch: %w", err)
	}
	return payload, nil
}

func buildRecoveryContext(checkpoint *recovery.Checkpoint) *recoveryContextDocument {
	if checkpoint == nil {
		return nil
	}
	return &recoveryContextDocument{
		CheckpointID: checkpoint.ID,
		ExecutionID:  checkpoint.ExecutionID,
		AssignmentID: checkpoint.AssignmentID,
		FencingToken: checkpoint.FencingToken,
		Sequence:     checkpoint.Sequence,
		StateVersion: checkpoint.StateVersion,
		Resource:     append(json.RawMessage(nil), checkpoint.Resource...),
		CreatedAt:    checkpoint.CreatedAt,
	}
}
