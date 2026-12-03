// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package dag

import (
	"errors"
	"fmt"
	"testing"
)

func testNode(id string) Node { return Node{ID: id, TaskType: "noop"} }

func issueCodes(t *testing.T, err error) map[string]bool {
	t.Helper()
	var validationErr *ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("error type = %T, want *ValidationError", err)
	}
	codes := make(map[string]bool, len(validationErr.Issues))
	for _, issue := range validationErr.Issues {
		codes[issue.Code] = true
	}
	return codes
}

func TestNewValidGraph(t *testing.T) {
	nodes := []Node{testNode("a"), testNode("b"), testNode("c"), testNode("d")}
	edges := []Edge{
		{From: StartNodeID, To: "a"},
		{From: StartNodeID, To: "b"},
		{From: "a", To: "c"},
		{From: "b", To: "c"},
		{From: "c", To: "d"},
		{From: "d", To: EndNodeID},
	}

	graph, err := New(nodes, edges)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	order := graph.TopologicalOrder()
	if len(order) != len(nodes) {
		t.Fatalf("TopologicalOrder() = %v, want %d nodes", order, len(nodes))
	}
	position := make(map[string]int, len(order))
	for i, id := range order {
		position[id] = i
	}
	for _, edge := range edges {
		if edge.From == StartNodeID || edge.To == EndNodeID {
			continue
		}
		if position[edge.From] >= position[edge.To] {
			t.Fatalf("edge %s -> %s violates topological order %v", edge.From, edge.To, order)
		}
	}

	if got := graph.EntryNodes(); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("EntryNodes() = %v, want [a b]", got)
	}
	if got := graph.Successors("a"); len(got) != 1 || got[0] != "c" {
		t.Fatalf("Successors(a) = %v, want [c]", got)
	}
	if got := graph.Predecessors("c"); len(got) != 2 {
		t.Fatalf("Predecessors(c) = %v, want 2 predecessors", got)
	}

	node, ok := graph.Node("c")
	if !ok || node.ID != "c" {
		t.Fatalf("Node(c) = (%v, %v), want c, true", node, ok)
	}
	if node.Join != JoinAll {
		t.Fatalf("default join = %q, want %q", node.Join, JoinAll)
	}
}

func TestGraphCopiesAreIsolated(t *testing.T) {
	graph, err := New([]Node{testNode("a")}, []Edge{
		{From: StartNodeID, To: "a"},
		{From: "a", To: EndNodeID},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	nodes := graph.Nodes()
	nodes[0].ID = "mutated"
	edges := graph.Edges()
	edges[0].To = "mutated"
	order := graph.TopologicalOrder()
	order[0] = "mutated"

	if graph.Nodes()[0].ID != "a" {
		t.Fatal("Nodes() exposed internal slice")
	}
	if graph.Edges()[0].To != "a" {
		t.Fatal("Edges() exposed internal slice")
	}
	if graph.TopologicalOrder()[0] != "a" {
		t.Fatal("TopologicalOrder() exposed internal slice")
	}
}

func TestNewRejectsInvalidGraph(t *testing.T) {
	tests := []struct {
		name  string
		nodes []Node
		edges []Edge
		code  string
	}{
		{"empty graph", nil, nil, "graph_empty"},
		{"reserved id", []Node{testNode(StartNodeID)}, nil, "node_id_reserved"},
		{"duplicate id", []Node{testNode("a"), testNode("a")}, nil, "node_id_duplicate"},
		{"empty task type", []Node{{ID: "a"}}, nil, "node_task_type_empty"},
		{"unsupported join", []Node{{ID: "a", TaskType: "noop", Join: "any"}}, nil, "node_join_unsupported"},
		{"unknown endpoint", []Node{testNode("a")}, []Edge{{From: "a", To: "ghost"}}, "edge_endpoint_unknown"},
		{"empty endpoint", []Node{testNode("a")}, []Edge{{From: "a"}}, "edge_endpoint_empty"},
		{"self loop", []Node{testNode("a")}, []Edge{
			{From: StartNodeID, To: "a"}, {From: "a", To: "a"}, {From: "a", To: EndNodeID},
		}, "edge_self_loop"},
		{"duplicate edge", []Node{testNode("a")}, []Edge{
			{From: StartNodeID, To: "a"}, {From: StartNodeID, To: "a"}, {From: "a", To: EndNodeID},
		}, "edge_duplicate"},
		{"edge from end", []Node{testNode("a")}, []Edge{
			{From: EndNodeID, To: "a"}, {From: StartNodeID, To: "a"}, {From: "a", To: EndNodeID},
		}, "edge_from_end"},
		{"edge to start", []Node{testNode("a")}, []Edge{
			{From: StartNodeID, To: "a"}, {From: "a", To: StartNodeID}, {From: "a", To: EndNodeID},
		}, "edge_to_start"},
		{"cycle", []Node{testNode("a"), testNode("b")}, []Edge{
			{From: StartNodeID, To: "a"}, {From: "a", To: "b"}, {From: "b", To: "a"}, {From: "b", To: EndNodeID},
		}, "cycle_detected"},
		{"unreachable node", []Node{testNode("a"), testNode("b")}, []Edge{
			{From: StartNodeID, To: "a"}, {From: "a", To: EndNodeID}, {From: "b", To: EndNodeID},
		}, "node_unreachable"},
		{"no path to end", []Node{testNode("a"), testNode("b")}, []Edge{
			{From: StartNodeID, To: "a"}, {From: "a", To: "b"}, {From: "a", To: EndNodeID},
		}, "node_no_path_to_end"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.nodes, tt.edges)
			if err == nil {
				t.Fatal("New() error = nil, want validation error")
			}
			codes := issueCodes(t, err)
			if !codes[tt.code] {
				t.Fatalf("error codes = %v, want %q", codes, tt.code)
			}
		})
	}
}

func TestNewRejectsTooManyNodes(t *testing.T) {
	nodes := make([]Node, 0, MaxNodes+1)
	for i := 0; i <= MaxNodes; i++ {
		nodes = append(nodes, testNode(fmt.Sprintf("n%d", i)))
	}
	_, err := New(nodes, nil)
	if err == nil {
		t.Fatal("New() error = nil, want validation error")
	}
	if codes := issueCodes(t, err); !codes["too_many_nodes"] {
		t.Fatalf("error codes = %v, want too_many_nodes", codes)
	}
}
