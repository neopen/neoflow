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
