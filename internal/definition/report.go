// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package definition

import (
	"errors"

	"github.com/neopen/neoflow/internal/domain/dag"
)

// Issue 是稳定可机读的校验问题，供 CLI、CI 与后续 API 映射错误。
type Issue struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Report 是一次定义校验的结构化结果。
type Report struct {
	Valid   bool    `json:"valid"`
	Name    string  `json:"name,omitempty"`
	Version uint64  `json:"version,omitempty"`
	Nodes   int     `json:"nodes"`
	Edges   int     `json:"edges"`
	Issues  []Issue `json:"issues,omitempty"`
}

// Validate 解析并校验定义，所有失败都归一化为稳定的 Issue 列表。
func Validate(data []byte) Report {
	parsed, err := Parse(data)
	if err != nil {
		return Report{Issues: Issues(err)}
	}
	return Report{
		Valid:   true,
		Name:    parsed.Name,
		Version: parsed.Version,
		Nodes:   len(parsed.Graph.Nodes()),
		Edges:   len(parsed.Graph.Edges()),
	}
}

// Issues 将解析错误转换为稳定错误码；未知错误保留原始信息。
func Issues(err error) []Issue {
	var definitionErr *Error
	if errors.As(err, &definitionErr) {
		return []Issue{{Code: definitionErr.Code, Message: definitionErr.Message}}
	}

	var validationErr *dag.ValidationError
	if errors.As(err, &validationErr) {
		issues := make([]Issue, 0, len(validationErr.Issues))
		for _, item := range validationErr.Issues {
			issues = append(issues, Issue{Code: item.Code, Message: item.Message})
		}
		return issues
	}
	return []Issue{{Code: "invalid_definition", Message: err.Error()}}
}
