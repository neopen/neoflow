// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package dag

import (
	"fmt"
	"strings"
)

// Issue 描述一条结构校验问题；Code 稳定，可用于测试与接口错误映射。
type Issue struct {
	Code    string
	Message string
}

// ValidationError 汇总全部结构问题，便于调用方一次展示所有错误。
type ValidationError struct {
	Issues []Issue
}

func (e *ValidationError) Error() string {
	parts := make([]string, 0, len(e.Issues))
	for _, issue := range e.Issues {
		parts = append(parts, fmt.Sprintf("%s: %s", issue.Code, issue.Message))
	}
	return "dag: invalid graph: " + strings.Join(parts, "; ")
}

// validate 先做结构检查，再在结构合法的基础上做可达性与环检测。
// 两阶段执行避免一个错误定义触发大量连锁噪声。
func validate(nodes []Node, edges []Edge) ([]string, error) {
	if issues := checkStructure(nodes, edges); len(issues) > 0 {
		return nil, &ValidationError{Issues: issues}
	}

	order, cyclic := topologicalOrder(nodes, edges)
	var issues []Issue
	if len(cyclic) > 0 {
		issues = append(issues, Issue{
			Code:    "cycle_detected",
			Message: fmt.Sprintf("cycle involves nodes %s", strings.Join(cyclic, ", ")),
		})
	}
	issues = append(issues, checkReachability(nodes, edges)...)
	if len(issues) > 0 {
		return nil, &ValidationError{Issues: issues}
	}
	return order, nil
}

// checkStructure 校验标识、端点、自环、重复边与规模上限。
func checkStructure(nodes []Node, edges []Edge) []Issue {
	var issues []Issue
	if len(nodes) == 0 {
		issues = append(issues, Issue{Code: "graph_empty", Message: "graph must contain at least one node"})
	}
	if len(nodes) > MaxNodes {
		issues = append(issues, Issue{
			Code:    "too_many_nodes",
			Message: fmt.Sprintf("node count %d exceeds limit %d", len(nodes), MaxNodes),
		})
	}
	if len(edges) > MaxEdges {
		issues = append(issues, Issue{
			Code:    "too_many_edges",
			Message: fmt.Sprintf("edge count %d exceeds limit %d", len(edges), MaxEdges),
		})
	}

	known := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		switch node.ID {
		case "":
			issues = append(issues, Issue{Code: "node_id_empty", Message: "node id must not be empty"})
		case StartNodeID, EndNodeID:
			issues = append(issues, Issue{
				Code:    "node_id_reserved",
				Message: fmt.Sprintf("node id %q is reserved", node.ID),
			})
		default:
			if _, exists := known[node.ID]; exists {
				issues = append(issues, Issue{
					Code:    "node_id_duplicate",
					Message: fmt.Sprintf("node id %q is duplicated", node.ID),
				})
			}
			known[node.ID] = struct{}{}
		}
		if node.TaskType == "" {
			issues = append(issues, Issue{
				Code:    "node_task_type_empty",
				Message: fmt.Sprintf("node %q must declare task type", node.ID),
			})
		}
		if node.Join != "" && node.Join != JoinAll {
			issues = append(issues, Issue{
				Code:    "node_join_unsupported",
				Message: fmt.Sprintf("node %q join %q is not supported in v0.1", node.ID, node.Join),
			})
		}
	}

	seenEdges := make(map[string]struct{}, len(edges))
	for _, edge := range edges {
		switch {
		case edge.From == "" || edge.To == "":
			issues = append(issues, Issue{Code: "edge_endpoint_empty", Message: "edge endpoints must not be empty"})
			continue
		case edge.From == edge.To:
			issues = append(issues, Issue{
				Code:    "edge_self_loop",
				Message: fmt.Sprintf("edge %q -> %q is a self loop", edge.From, edge.To),
			})
		case edge.From == EndNodeID:
			issues = append(issues, Issue{Code: "edge_from_end", Message: "END must not have outgoing edges"})
		case edge.To == StartNodeID:
			issues = append(issues, Issue{Code: "edge_to_start", Message: "START must not have incoming edges"})
		}
		if !isKnown(edge.From, known) || !isKnown(edge.To, known) {
			issues = append(issues, Issue{
				Code:    "edge_endpoint_unknown",
				Message: fmt.Sprintf("edge %q -> %q references unknown node", edge.From, edge.To),
			})
			continue
		}
		key := edge.From + "\x00" + edge.To
		if _, exists := seenEdges[key]; exists {
			issues = append(issues, Issue{
				Code:    "edge_duplicate",
				Message: fmt.Sprintf("edge %q -> %q is duplicated", edge.From, edge.To),
			})
		}
		seenEdges[key] = struct{}{}
	}
	return issues
}

func isKnown(id string, known map[string]struct{}) bool {
	if id == StartNodeID || id == EndNodeID {
		return true
	}
	_, ok := known[id]
	return ok
}

// topologicalOrder 使用 Kahn 算法；返回拓扑序与环上剩余节点。
func topologicalOrder(nodes []Node, edges []Edge) ([]string, []string) {
	indegree := make(map[string]int, len(nodes))
	successors := make(map[string][]string, len(nodes))
	for _, node := range nodes {
		indegree[node.ID] = 0
	}
	for _, edge := range edges {
		if _, from := indegree[edge.From]; !from {
			continue
		}
		if _, to := indegree[edge.To]; !to {
			continue
		}
		successors[edge.From] = append(successors[edge.From], edge.To)
		indegree[edge.To]++
	}

	queue := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if indegree[node.ID] == 0 {
			queue = append(queue, node.ID)
		}
	}
	order := make([]string, 0, len(nodes))
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		order = append(order, id)
		for _, next := range successors[id] {
			indegree[next]--
			if indegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if len(order) == len(nodes) {
		return order, nil
	}

	cyclic := make([]string, 0)
	for _, node := range nodes {
		if indegree[node.ID] > 0 {
			cyclic = append(cyclic, node.ID)
		}
	}
	return nil, cyclic
}

// checkReachability 要求每个节点从 START 可达，且能到达 END。
func checkReachability(nodes []Node, edges []Edge) []Issue {
	outgoing := make(map[string][]string, len(nodes)+2)
	incoming := make(map[string][]string, len(nodes)+2)
	for _, edge := range edges {
		outgoing[edge.From] = append(outgoing[edge.From], edge.To)
		incoming[edge.To] = append(incoming[edge.To], edge.From)
	}

	fromStart := reachable(StartNodeID, outgoing)
	toEnd := reachable(EndNodeID, incoming)

	var issues []Issue
	for _, node := range nodes {
		if !fromStart[node.ID] {
			issues = append(issues, Issue{
				Code:    "node_unreachable",
				Message: fmt.Sprintf("node %q is unreachable from START", node.ID),
			})
		}
		if !toEnd[node.ID] {
			issues = append(issues, Issue{
				Code:    "node_no_path_to_end",
				Message: fmt.Sprintf("node %q cannot reach END", node.ID),
			})
		}
	}
	return issues
}

func reachable(start string, adjacency map[string][]string) map[string]bool {
	visited := map[string]bool{start: true}
	queue := []string{start}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, next := range adjacency[id] {
			if !visited[next] {
				visited[next] = true
				queue = append(queue, next)
			}
		}
	}
	return visited
}
