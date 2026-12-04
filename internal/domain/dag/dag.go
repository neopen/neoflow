// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package dag 定义工作流的有向无环图静态模型、结构校验与拓扑序。
// Workflow 聚合不感知 DAG 结构，二者通过定义版本关联。
package dag

import (
	"time"

	"github.com/neopen/neoflow/internal/domain/sandbox"
)

// StartNodeID 与 EndNodeID 是保留的虚拟节点标识，不可用作真实节点。
const (
	StartNodeID = "START"
	EndNodeID   = "END"
)

// 单张图的结构上限，防止异常定义耗尽控制面资源。
const (
	MaxNodes = 1000
	MaxEdges = 5000

	// DefaultPriority 是节点未声明优先级时采用的规范默认值。
	DefaultPriority = 50
	// MinPriority 与 MaxPriority 是规范允许的优先级范围，0 最高。
	MinPriority = 0
	MaxPriority = 100

	// DefaultMaxAttempts 表示不自动重试。
	DefaultMaxAttempts = 1
	// MaxAttemptsLimit 限制单节点自动重试次数。
	MaxAttemptsLimit = 10
)

// JoinPolicy 决定多前驱全部完成时的推进条件；v0.1 仅支持 all。
type JoinPolicy string

// JoinAll 表示所有前驱成功后节点才就绪。
const JoinAll JoinPolicy = "all"

// Node 是图中的一个任务节点定义，不含运行时状态。
type Node struct {
	ID             string
	TaskType       string
	Agent          string
	ExecutionTrust sandbox.TrustLevel
	SandboxPolicy  *sandbox.Policy
	Priority       int
	Timeout        time.Duration
	MaxAttempts    int
	RetryBackoff   time.Duration
	Join           JoinPolicy
}

func (n Node) clone() Node {
	n.SandboxPolicy = n.SandboxPolicy.Clone()
	return n
}

// Edge 是从 From 指向 To 的依赖边；条件边在后续版本引入。
type Edge struct {
	From string
	To   string
}

// Graph 构造后不可变；任何结构错误都会阻止实例产生。
type Graph struct {
	nodes    []Node
	edges    []Edge
	byID     map[string]Node
	order    []string
	outgoing map[string][]string
	incoming map[string][]string
}

// New 校验全部结构规则后构建不可变图。
func New(nodes []Node, edges []Edge) (*Graph, error) {
	order, err := validate(nodes, edges)
	if err != nil {
		return nil, err
	}

	g := &Graph{
		nodes:    append([]Node(nil), nodes...),
		edges:    append([]Edge(nil), edges...),
		byID:     make(map[string]Node, len(nodes)),
		order:    order,
		outgoing: make(map[string][]string, len(nodes)+2),
		incoming: make(map[string][]string, len(nodes)+2),
	}
	for i, node := range g.nodes {
		if node.Join == "" {
			g.nodes[i].Join = JoinAll
		}
		g.nodes[i] = g.nodes[i].clone()
		g.byID[node.ID] = g.nodes[i].clone()
	}
	for _, edge := range edges {
		g.outgoing[edge.From] = append(g.outgoing[edge.From], edge.To)
		g.incoming[edge.To] = append(g.incoming[edge.To], edge.From)
	}
	return g, nil
}

// Nodes 返回节点副本，调用方无法修改图内部状态。
func (g *Graph) Nodes() []Node {
	nodes := make([]Node, len(g.nodes))
	for i, node := range g.nodes {
		nodes[i] = node.clone()
	}
	return nodes
}

// Edges 返回边副本。
func (g *Graph) Edges() []Edge { return append([]Edge(nil), g.edges...) }

// Node 按标识查找节点。
func (g *Graph) Node(id string) (Node, bool) {
	node, ok := g.byID[id]
	return node.clone(), ok
}

// TopologicalOrder 返回真实节点的拓扑序，START/END 不包含在内。
func (g *Graph) TopologicalOrder() []string { return append([]string(nil), g.order...) }

// Successors 返回节点的直接后继标识副本。
func (g *Graph) Successors(id string) []string { return append([]string(nil), g.outgoing[id]...) }

// Predecessors 返回节点的直接前驱标识副本。
func (g *Graph) Predecessors(id string) []string { return append([]string(nil), g.incoming[id]...) }

// EntryNodes 返回直接由 START 触发的入口节点，顺序与定义一致。
func (g *Graph) EntryNodes() []string { return append([]string(nil), g.outgoing[StartNodeID]...) }
