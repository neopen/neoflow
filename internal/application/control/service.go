// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package controlapp 应用控制确认与最终结果。
package controlapp

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

// AcknowledgementInput 是已校验的控制确认。
type AcknowledgementInput struct {
	ControlID      string
	SubjectID      string
	Status         string
	RejectionCode  string
	Message        string
	AcknowledgedAt time.Time
}

// ResultInput 是已校验的控制结果。
type ResultInput struct {
	ControlID   string
	SubjectID   string
	Status      string
	Message     string
	CompletedAt time.Time
}

// RunTerminator 在控制命令无法生效时终止运行；调用方必须复用当前事务。
type RunTerminator interface {
	FailRunForControl(ctx context.Context, store ports.Store, runID, code, reason string) error
}

// Service 维护控制请求的 ACK 与结果状态。
type Service struct {
	tx         ports.Transactor
	clock      ports.Clock
	terminator RunTerminator
}

// NewService 构造控制结果服务。
func NewService(tx ports.Transactor, clock ports.Clock, terminator RunTerminator) (*Service, error) {
	if tx == nil || clock == nil || terminator == nil {
		return nil, errors.New("control service: dependencies must not be nil")
	}
	return &Service{tx: tx, clock: clock, terminator: terminator}, nil
}

// HandleAcknowledgement 应用控制确认；迟到或重复确认被忽略。
func (s *Service) HandleAcknowledgement(ctx context.Context, input AcknowledgementInput) (bool, error) {
	if input.ControlID == "" {
		return false, fmt.Errorf("%w: control id must not be empty", ports.ErrInvalidMessage)
	}
	var applied bool
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Controls().Get(ctx, input.ControlID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if record.Status != control.StatusPending {
			return nil
		}
		if input.SubjectID != "" && input.SubjectID != record.ExecutionID && input.SubjectID != record.AssignmentID {
			return nil
		}
		expected := record.Revision
		now := s.clock.Now()
		switch input.Status {
		case "ACCEPTED":
			if err := record.Accept(now); err != nil {
				return err
			}
		case "REJECTED":
			if err := record.Reject(now, input.RejectionCode, input.Message); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: unknown acknowledgement status %q", ports.ErrInvalidMessage, input.Status)
		}
		if err := store.Controls().Update(ctx, record, expected); err != nil {
			return err
		}
		applied = true
		if record.Status == control.StatusRejected {
			return s.handleControlFailure(ctx, store, record, "CONTROL_REJECTED", input.Message, now)
		}
		return nil
	}); err != nil {
		return false, fmt.Errorf("handle control acknowledgement: %w", err)
	}
	return applied, nil
}

// HandleResult 应用控制最终结果；已终结控制请求的结果被忽略。
func (s *Service) HandleResult(ctx context.Context, input ResultInput) (bool, error) {
	if input.ControlID == "" {
		return false, fmt.Errorf("%w: control id must not be empty", ports.ErrInvalidMessage)
	}
	var applied bool
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		record, err := store.Controls().Get(ctx, input.ControlID)
		if err != nil {
			if errors.Is(err, ports.ErrNotFound) {
				return nil
			}
			return err
		}
		if record.Terminal() {
			return nil
		}
		if input.SubjectID != "" && input.SubjectID != record.ExecutionID && input.SubjectID != record.AssignmentID {
			return nil
		}
		expected := record.Revision
		now := s.clock.Now()
		if err := record.Complete(now, input.Status, input.Message); err != nil {
			return err
		}
		if err := store.Controls().Update(ctx, record, expected); err != nil {
			return err
		}
		if record.Status == control.StatusFailed {
			applied = true
			return s.handleControlFailure(ctx, store, record, "CONTROL_FAILED", input.Message, now)
		}
		if err := s.advancePauseIfComplete(ctx, store, record); err != nil {
			return err
		}
		applied = true
		return nil
	}); err != nil {
		return false, fmt.Errorf("handle control result: %w", err)
	}
	return applied, nil
}

// ExpireStaleControls 将超过 apply_deadline_at 的控制请求置为 EXPIRED，并对 PAUSE/RESUME fail-closed。
func (s *Service) ExpireStaleControls(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	now := s.clock.Now()
	expired := 0
	if err := s.tx.WithinTx(ctx, func(ctx context.Context, store ports.Store) error {
		listed, err := store.Controls().ListOverdue(ctx, now, limit)
		if err != nil {
			return err
		}
		for _, candidate := range listed {
			record, err := store.Controls().Get(ctx, candidate.ID)
			if err != nil {
				if errors.Is(err, ports.ErrNotFound) {
					continue
				}
				return err
			}
			if record.Terminal() || record.ApplyDeadlineAt == nil || record.ApplyDeadlineAt.After(now) {
				continue
			}
			expected := record.Revision
			if err := record.Expire(now); err != nil {
				return err
			}
			if err := store.Controls().Update(ctx, record, expected); err != nil {
				return err
			}
			expired++
			if err := s.handleControlFailure(ctx, store, record, "CONTROL_EXPIRED",
				"control apply deadline exceeded", now); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return 0, fmt.Errorf("expire stale controls: %w", err)
	}
	return expired, nil
}

func (s *Service) handleControlFailure(ctx context.Context, store ports.Store, record *control.Request, code, reason string, now time.Time) error {
	if record.CommandType != "PAUSE" && record.CommandType != "RESUME" {
		return nil
	}
	if reason == "" {
		reason = code
	}
	if err := s.terminator.FailRunForControl(ctx, store, record.RunID, code, reason); err != nil {
		return err
	}
	return s.expireSiblingControls(ctx, store, record, now)
}

func (s *Service) expireSiblingControls(ctx context.Context, store ports.Store, record *control.Request, now time.Time) error {
	items, err := store.Controls().ListByRun(ctx, record.RunID)
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.ID == record.ID || item.Terminal() {
			continue
		}
		expected := item.Revision
		if err := item.Expire(now); err != nil {
			return err
		}
		if err := store.Controls().Update(ctx, item, expected); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) advancePauseIfComplete(ctx context.Context, store ports.Store, record *control.Request) error {
	if record.CommandType != "PAUSE" {
		return nil
	}
	if record.Status != control.StatusCompleted && record.Status != control.StatusNotApplicable {
		return nil
	}
	controls, err := store.Controls().ListByRun(ctx, record.RunID)
	if err != nil {
		return err
	}
	for _, item := range controls {
		if item.CommandType != "PAUSE" {
			continue
		}
		if item.Status != control.StatusCompleted && item.Status != control.StatusNotApplicable {
			return nil
		}
	}
	run, err := store.Runs().Get(ctx, record.TenantID, record.WorkflowID, record.RunID)
	if err != nil {
		return err
	}
	if run.State != execution.RunPausing {
		return nil
	}
	now := s.clock.Now()
	expectedRun := run.Revision
	if err := run.MarkPaused(now); err != nil {
		return err
	}
	if err := store.Runs().Update(ctx, run, expectedRun); err != nil {
		return err
	}
	item, err := store.Workflows().Get(ctx, record.TenantID, record.WorkflowID)
	if err != nil {
		return err
	}
	if item.Status != workflow.StatusPausing {
		return nil
	}
	expectedWorkflow := item.Revision
	if err := item.TransitionTo(workflow.StatusPaused, now); err != nil {
		return err
	}
	return store.Workflows().Update(ctx, item, expectedWorkflow)
}
