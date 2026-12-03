// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package statemachine 提供不可变的状态迁移表，供各聚合复用。
package statemachine

import "fmt"

// Transition 描述一条合法的状态迁移。
type Transition[S comparable] struct {
	From S
	To   S
}

// Machine 是一个不可变的状态迁移表，可被多个聚合共享。
type Machine[S comparable] struct {
	entity      string
	transitions map[S]map[S]struct{}
}

// New 校验迁移定义的合法性并构建状态机。
func New[S comparable](entity string, transitions []Transition[S]) (*Machine[S], error) {
	if entity == "" {
		return nil, fmt.Errorf("statemachine: entity must not be empty")
	}
	machine := &Machine[S]{entity: entity, transitions: make(map[S]map[S]struct{})}
	for _, transition := range transitions {
		if transition.From == transition.To {
			return nil, fmt.Errorf("%s: self transition %v is not allowed", entity, transition.From)
		}
		targets, ok := machine.transitions[transition.From]
		if !ok {
			targets = make(map[S]struct{})
			machine.transitions[transition.From] = targets
		}
		if _, duplicate := targets[transition.To]; duplicate {
			return nil, fmt.Errorf("%s: duplicate transition %v -> %v", entity, transition.From, transition.To)
		}
		targets[transition.To] = struct{}{}
	}
	return machine, nil
}

// Entity 返回状态机对应的实体名。
func (m *Machine[S]) Entity() string { return m.entity }

// CanTransition 判断一次迁移是否已定义。
func (m *Machine[S]) CanTransition(from, to S) bool {
	targets, ok := m.transitions[from]
	if !ok {
		return false
	}
	_, ok = targets[to]
	return ok
}

// Ensure 在迁移不合法时返回 InvalidTransitionError。
func (m *Machine[S]) Ensure(from, to S) error {
	if m.CanTransition(from, to) {
		return nil
	}
	return &InvalidTransitionError{Entity: m.entity, From: fmt.Sprint(from), To: fmt.Sprint(to)}
}

// InvalidTransitionError 描述一次被拒绝的状态迁移。
type InvalidTransitionError struct {
	Entity string
	From   string
	To     string
}

// Error 实现 error 接口，保留实体与迁移双方的状态。
func (e *InvalidTransitionError) Error() string {
	return fmt.Sprintf("%s: invalid transition %s -> %s", e.Entity, e.From, e.To)
}
