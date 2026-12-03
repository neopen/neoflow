// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package dag

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type recordingExecutor struct {
	mu       sync.Mutex
	executed []string
	failOn   map[string]error
	before   func(node Node)
}

func (r *recordingExecutor) Execute(ctx context.Context, node Node) error {
	if r.before != nil {
		r.before(node)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.executed = append(r.executed, node.ID)
	if err := r.failOn[node.ID]; err != nil {
		return err
	}
	return ctx.Err()
}

func chainGraph(t *testing.T, ids ...string) *Graph {
	t.Helper()
	nodes := make([]Node, 0, len(ids))
	edges := make([]Edge, 0, len(ids)+1)
	previous := StartNodeID
	for _, id := range ids {
		nodes = append(nodes, testNode(id))
		edges = append(edges, Edge{From: previous, To: id})
		previous = id
	}
	edges = append(edges, Edge{From: previous, To: EndNodeID})
	graph, err := New(nodes, edges)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return graph
}

func TestEngineLinearSuccess(t *testing.T) {
	graph := chainGraph(t, "a", "b", "c")
	executor := &recordingExecutor{}
	engine, err := NewEngine(executor)
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	result, err := engine.Run(context.Background(), graph)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.Status != WorkflowSucceeded {
		t.Fatalf("status = %q, want %q", result.Status, WorkflowSucceeded)
	}
	for _, id := range []string{"a", "b", "c"} {
		if result.NodeStates[id] != NodeSucceeded {
			t.Fatalf("node %s state = %q, want %q", id, result.NodeStates[id], NodeSucceeded)
		}
	}
	if len(executor.executed) != 3 {
		t.Fatalf("executed = %v, want 3 nodes", executor.executed)
	}
}

func TestEngineRunsReadyNodesConcurrently(t *testing.T) {
	graph, err := New([]Node{testNode("a"), testNode("b"), testNode("c")}, []Edge{
		{From: StartNodeID, To: "a"},
		{From: StartNodeID, To: "b"},
		{From: "a", To: "c"},
		{From: "b", To: "c"},
		{From: "c", To: EndNodeID},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	started := make(chan struct{}, 2)
	release := make(chan struct{})
	executor := &recordingExecutor{before: func(node Node) {
		if node.ID == "a" || node.ID == "b" {
			started <- struct{}{}
			<-release
		}
	}}
	engine, err := NewEngine(executor)
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	type outcome struct {
		result Result
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, runErr := engine.Run(context.Background(), graph)
		done <- outcome{result, runErr}
	}()

	timeout := time.After(5 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-timeout:
			t.Fatal("ready nodes did not run concurrently")
		}
	}
	close(release)

	select {
	case out := <-done:
		if out.err != nil {
			t.Fatalf("Run() error = %v", out.err)
		}
		if out.result.Status != WorkflowSucceeded {
			t.Fatalf("status = %q, want %q", out.result.Status, WorkflowSucceeded)
		}
	case <-timeout:
		t.Fatal("Run() did not finish")
	}
}

func TestEngineStopsAfterFailure(t *testing.T) {
	graph := chainGraph(t, "a", "b")
	executor := &recordingExecutor{failOn: map[string]error{"a": errors.New("boom")}}
	engine, err := NewEngine(executor)
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	result, err := engine.Run(context.Background(), graph)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.Status != WorkflowFailed || result.FailedNode != "a" {
		t.Fatalf("result = %+v, want FAILED on a", result)
	}
	if result.NodeStates["b"] != NodePending {
		t.Fatalf("node b state = %q, want %q", result.NodeStates["b"], NodePending)
	}
	if len(executor.executed) != 1 || executor.executed[0] != "a" {
		t.Fatalf("executed = %v, want only a", executor.executed)
	}
}

func TestEngineCanceledContext(t *testing.T) {
	graph := chainGraph(t, "a")
	engine, err := NewEngine(&recordingExecutor{})
	if err != nil {
		t.Fatalf("NewEngine() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := engine.Run(ctx, graph)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
	if result.Status != WorkflowFailed {
		t.Fatalf("status = %q, want %q", result.Status, WorkflowFailed)
	}
}

func TestNodeStateMachineRejectsInvalidTransition(t *testing.T) {
	cases := []struct {
		from NodeState
		to   NodeState
	}{
		{NodePending, NodeRunning},
		{NodePending, NodeSucceeded},
		{NodeReady, NodeSucceeded},
		{NodeSucceeded, NodeFailed},
		{NodeFailed, NodeSucceeded},
	}
	for _, tt := range cases {
		if err := nodeMachine.Ensure(tt.from, tt.to); err == nil {
			t.Fatalf("transition %s -> %s = nil error, want invalid", tt.from, tt.to)
		}
	}
}

func TestNewEngineRejectsNilExecutor(t *testing.T) {
	if _, err := NewEngine(nil); err == nil {
		t.Fatal("NewEngine(nil) error = nil, want error")
	}
}
