// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package statemachine

import (
	"errors"
	"strings"
	"testing"
)

type state string

const (
	stateA state = "A"
	stateB state = "B"
	stateC state = "C"
)

func TestNewRejectsInvalidDefinitions(t *testing.T) {
	tests := map[string]struct {
		entity      string
		transitions []Transition[state]
		want        string
	}{
		"empty entity": {entity: "", want: "entity must not be empty"},
		"self loop":    {entity: "x", transitions: []Transition[state]{{From: stateA, To: stateA}}, want: "self transition"},
		"duplicate": {
			entity:      "x",
			transitions: []Transition[state]{{From: stateA, To: stateB}, {From: stateA, To: stateB}},
			want:        "duplicate transition",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := New(test.entity, test.transitions)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want containing %q", err, test.want)
			}
		})
	}
}

func TestMachineTransitions(t *testing.T) {
	machine, err := New("demo", []Transition[state]{{From: stateA, To: stateB}, {From: stateB, To: stateC}})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if !machine.CanTransition(stateA, stateB) {
		t.Error("A -> B should be allowed")
	}
	if machine.CanTransition(stateA, stateC) {
		t.Error("A -> C should not be allowed")
	}
	if machine.CanTransition(stateC, stateA) {
		t.Error("C -> A should not be allowed")
	}
	if err := machine.Ensure(stateA, stateB); err != nil {
		t.Errorf("Ensure(A, B) error = %v", err)
	}
}

func TestEnsureReturnsTypedError(t *testing.T) {
	machine, err := New("demo", []Transition[state]{{From: stateA, To: stateB}})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	err = machine.Ensure(stateB, stateA)
	var transitionErr *InvalidTransitionError
	if !errors.As(err, &transitionErr) {
		t.Fatalf("error type = %T, want *InvalidTransitionError", err)
	}
	if transitionErr.Entity != "demo" || transitionErr.From != "B" || transitionErr.To != "A" {
		t.Errorf("unexpected error: %+v", transitionErr)
	}
}
