// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package workflow

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/domain/statemachine"
)

var testNow = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

func validParams() NewParams {
	return NewParams{
		ID:                "wf-1",
		TenantID:          "tenant-1",
		Name:              "video pipeline",
		DefinitionVersion: "1.0.0",
		Now:               testNow,
	}
}

func TestNewWorkflow(t *testing.T) {
	workflow, err := New(validParams())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if workflow.Status != StatusDraft || workflow.Revision != 1 {
		t.Errorf("unexpected initial state: %+v", workflow)
	}
	if !workflow.CreatedAt.Equal(testNow) || !workflow.UpdatedAt.Equal(testNow) {
		t.Errorf("timestamps not set: %+v", workflow)
	}
}

func TestNewWorkflowRejectsInvalidInput(t *testing.T) {
	tests := map[string]func(*NewParams){
		"missing id":      func(p *NewParams) { p.ID = " " },
		"missing tenant":  func(p *NewParams) { p.TenantID = "" },
		"missing name":    func(p *NewParams) { p.Name = "" },
		"long name":       func(p *NewParams) { p.Name = strings.Repeat("x", maxNameLength+1) },
		"missing version": func(p *NewParams) { p.DefinitionVersion = "" },
		"zero created at": func(p *NewParams) { p.Now = time.Time{} },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			params := validParams()
			mutate(&params)
			if _, err := New(params); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestValidTransitions(t *testing.T) {
	workflow, err := New(validParams())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	later := testNow.Add(time.Minute)
	for _, next := range []Status{StatusReady, StatusRunning, StatusPausing, StatusPaused, StatusRunning, StatusSucceeded} {
		if err := workflow.TransitionTo(next, later); err != nil {
			t.Fatalf("TransitionTo(%s) error = %v", next, err)
		}
	}
	if workflow.Status != StatusSucceeded || workflow.Revision != 7 {
		t.Errorf("unexpected final state: %+v", workflow)
	}
	if !workflow.UpdatedAt.Equal(later) {
		t.Errorf("updated at = %v", workflow.UpdatedAt)
	}
}

func TestInvalidTransition(t *testing.T) {
	workflow, err := New(validParams())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	err = workflow.TransitionTo(StatusSucceeded, testNow)
	var transitionErr *statemachine.InvalidTransitionError
	if !errors.As(err, &transitionErr) {
		t.Fatalf("error type = %T, want *InvalidTransitionError", err)
	}
	if workflow.Status != StatusDraft || workflow.Revision != 1 {
		t.Errorf("state must not change on failed transition: %+v", workflow)
	}
}

func TestPublishDefinition(t *testing.T) {
	workflow, err := New(validParams())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if err := workflow.TransitionTo(StatusReady, testNow); err != nil {
		t.Fatalf("TransitionTo() error = %v", err)
	}

	publishedAt := testNow.Add(time.Minute)
	if err := workflow.PublishDefinition("2.0.0", publishedAt); err != nil {
		t.Fatalf("PublishDefinition() error = %v", err)
	}
	if workflow.DefinitionVersion != "2.0.0" || workflow.Revision != 3 {
		t.Errorf("unexpected state after publish: %+v", workflow)
	}
	if !workflow.UpdatedAt.Equal(publishedAt) {
		t.Errorf("updated at = %v, want %v", workflow.UpdatedAt, publishedAt)
	}
}

func TestPublishDefinitionRejectsInvalidInput(t *testing.T) {
	tests := map[string]struct {
		setup   func(*Workflow)
		version string
		now     time.Time
	}{
		"same version":  {version: "1.0.0", now: testNow.Add(time.Minute)},
		"empty version": {version: " ", now: testNow.Add(time.Minute)},
		"zero time":     {version: "2.0.0"},
		"running": {
			setup: func(w *Workflow) {
				_ = w.TransitionTo(StatusReady, testNow)
				_ = w.TransitionTo(StatusRunning, testNow)
			},
			version: "2.0.0",
			now:     testNow.Add(time.Minute),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			workflow, err := New(validParams())
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			if tc.setup != nil {
				tc.setup(workflow)
			}
			before := workflow.Clone()
			if err := workflow.PublishDefinition(tc.version, tc.now); err == nil {
				t.Fatal("expected error")
			}
			if workflow.DefinitionVersion != before.DefinitionVersion || workflow.Revision != before.Revision || workflow.Status != before.Status {
				t.Errorf("state changed on failed publish: %+v", workflow)
			}
		})
	}
}

func TestTerminalStates(t *testing.T) {
	terminal := []Status{StatusCancelled, StatusSucceeded, StatusFailed, StatusTimedOut}
	for _, status := range terminal {
		if !status.Terminal() {
			t.Errorf("%s should be terminal", status)
		}
	}
	for _, status := range []Status{StatusDraft, StatusReady, StatusRunning, StatusPausing, StatusPaused, StatusCancelling} {
		if status.Terminal() {
			t.Errorf("%s should not be terminal", status)
		}
	}
}

func TestCloneIsIndependent(t *testing.T) {
	workflow, err := New(validParams())
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	clone := workflow.Clone()
	clone.Status = StatusRunning
	clone.Revision = 99
	if workflow.Status != StatusDraft || workflow.Revision != 1 {
		t.Errorf("clone mutation leaked into original: %+v", workflow)
	}
}
