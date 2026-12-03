// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package dag

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Executor 执行单个节点，由接入层实现；v0.1 由测试执行器驱动。
type Executor interface {
	Execute(ctx context.Context, node Node) error
}

// Result 是推进结束时的只读快照；节点失败是正常结果，由 Status 表达。
type Result struct {
	Status     WorkflowState
	NodeStates map[string]NodeState
	FailedNode string
}

// Engine 按依赖波次推进 DAG，同一波次内就绪节点并发执行。
type Engine struct {
	executor Executor
}

// NewEngine 构造推进引擎。
func NewEngine(executor Executor) (*Engine, error) {
	if executor == nil {
		return nil, errors.New("dag: executor must not be nil")
	}
	return &Engine{executor: executor}, nil
}

// Run 从入口节点推进到全部成功；任一节点失败立即停止后续派发。
// 节点执行失败通过 Result 返回；只有上下文取消等基础设施问题才返回 error。
func (e *Engine) Run(ctx context.Context, graph *Graph) (Result, error) {
	states := make(map[string]NodeState, len(graph.Nodes()))
	pending := make(map[string]int, len(graph.Nodes()))
	for _, node := range graph.Nodes() {
		states[node.ID] = NodePending
		for _, predecessor := range graph.Predecessors(node.ID) {
			if predecessor != StartNodeID {
				pending[node.ID]++
			}
		}
		if pending[node.ID] == 0 {
			if err := apply(states, node.ID, NodeReady); err != nil {
				return Result{}, err
			}
		}
	}

	for {
		if err := ctx.Err(); err != nil {
			return snapshot(states, WorkflowFailed, ""), err
		}

		wave := readyNodes(states)
		if len(wave) == 0 {
			return snapshot(states, WorkflowSucceeded, ""), nil
		}

		results := make([]error, len(wave))
		var wg sync.WaitGroup
		for i, id := range wave {
			if err := apply(states, id, NodeRunning); err != nil {
				return Result{}, err
			}
			node, _ := graph.Node(id)
			wg.Add(1)
			go func(index int, node Node) {
				defer wg.Done()
				results[index] = e.executor.Execute(ctx, node)
			}(i, node)
		}
		wg.Wait()

		if err := ctx.Err(); err != nil {
			return snapshot(states, WorkflowFailed, ""), err
		}

		for i, id := range wave {
			if results[i] != nil {
				if err := apply(states, id, NodeFailed); err != nil {
					return Result{}, err
				}
				return snapshot(states, WorkflowFailed, id), nil
			}
			if err := apply(states, id, NodeSucceeded); err != nil {
				return Result{}, err
			}
		}

		for _, id := range wave {
			for _, successor := range graph.Successors(id) {
				if successor == EndNodeID {
					continue
				}
				pending[successor]--
				if pending[successor] == 0 && states[successor] == NodePending {
					if err := apply(states, successor, NodeReady); err != nil {
						return Result{}, err
					}
				}
			}
		}
	}
}

func readyNodes(states map[string]NodeState) []string {
	var ready []string
	for id, state := range states {
		if state == NodeReady {
			ready = append(ready, id)
		}
	}
	return ready
}

// apply 先经状态机校验再写入，非法迁移属于内部缺陷。
func apply(states map[string]NodeState, id string, next NodeState) error {
	if err := nodeMachine.Ensure(states[id], next); err != nil {
		return fmt.Errorf("dag: node %q: %w", id, err)
	}
	states[id] = next
	return nil
}

func snapshot(states map[string]NodeState, status WorkflowState, failedNode string) Result {
	copied := make(map[string]NodeState, len(states))
	for id, state := range states {
		copied[id] = state
	}
	return Result{Status: status, NodeStates: copied, FailedNode: failedNode}
}
