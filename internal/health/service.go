// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package health 聚合依赖探活结果，供就绪探针使用。
package health

import (
	"context"
	"time"
)

// 探活状态取值。
const (
	StatusOK     = "ok"
	StatusFailed = "failed"
)

// Checker 表示一项可独立探活的基础依赖。
type Checker interface {
	Name() string
	Check(ctx context.Context) error
}

// Result 是单个依赖的检查结果。
type Result struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// Report 是全部依赖的聚合检查结果。
type Report struct {
	Status string   `json:"status"`
	Checks []Result `json:"checks"`
}

// Service 聚合所有依赖检查，用于就绪探针。
type Service struct {
	timeout  time.Duration
	checkers []Checker
}

// New 构造聚合检查器，每项检查最多耗时 timeout。
func New(timeout time.Duration, checkers ...Checker) *Service {
	return &Service{timeout: timeout, checkers: checkers}
}

// Check 顺序执行全部检查，任一失败即标记整体失败。
func (s *Service) Check(ctx context.Context) Report {
	report := Report{Status: StatusOK, Checks: make([]Result, 0, len(s.checkers))}
	for _, checker := range s.checkers {
		checkCtx, cancel := context.WithTimeout(ctx, s.timeout)
		err := checker.Check(checkCtx)
		cancel()

		result := Result{Name: checker.Name(), Status: StatusOK}
		if err != nil {
			report.Status = StatusFailed
			result.Status = StatusFailed
			result.Error = err.Error()
		}
		report.Checks = append(report.Checks, result)
	}
	return report
}
