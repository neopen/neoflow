// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package definition 以严格模式加载并校验 neoflow.io/v1alpha1 工作流定义。
// YAML 是 v0.1 唯一编排入口，解析结果在通过校验后转换为不可变的 DAG。
package definition

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"

	"github.com/neopen/neoflow/internal/domain/dag"
)

// 当前支持的 API 版本与资源类型。
const (
	APIVersion = "neoflow.io/v1alpha1"
	Kind       = "Workflow"
)

const maxNameLength = 256

// Definition 是通过校验的不可变工作流定义。
type Definition struct {
	Name    string
	Version uint64
	Graph   *dag.Graph
}

// Error 描述解析或语义校验失败；Code 稳定可用于接口错误映射。
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("definition: %s: %s", e.Code, e.Message) }

type document struct {
	APIVersion string   `yaml:"apiVersion"`
	Kind       string   `yaml:"kind"`
	Metadata   metadata `yaml:"metadata"`
	Spec       spec     `yaml:"spec"`
}

type metadata struct {
	Name    string `yaml:"name"`
	Version uint64 `yaml:"version"`
}

type spec struct {
	Nodes []nodeSpec `yaml:"nodes"`
	Edges []edgeSpec `yaml:"edges"`
}

type nodeSpec struct {
	ID       string         `yaml:"id"`
	TaskType string         `yaml:"taskType"`
	Agent    string         `yaml:"agent"`
	Join     dag.JoinPolicy `yaml:"join"`
	Timeout  string         `yaml:"timeout"`
	Retry    *retrySpec     `yaml:"retry"`
}

type retrySpec struct {
	MaxAttempts int    `yaml:"maxAttempts"`
	Backoff     string `yaml:"backoff"`
}

type edgeSpec struct {
	From      string `yaml:"from"`
	To        string `yaml:"to"`
	Condition string `yaml:"condition"`
}

// Parse 严格解析 YAML：未知字段、不支持的版本/类型、v0.1 未支持的语义与非法 DAG 均返回错误。
func Parse(data []byte) (*Definition, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, &Error{Code: "yaml_empty", Message: "definition document is empty"}
	}

	var doc document
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, &Error{Code: "yaml_empty", Message: "definition document is empty"}
		}
		return nil, &Error{Code: "yaml_invalid", Message: err.Error()}
	}

	if doc.APIVersion != APIVersion {
		return nil, &Error{
			Code:    "api_version_unsupported",
			Message: fmt.Sprintf("apiVersion %q is not supported, want %q", doc.APIVersion, APIVersion),
		}
	}
	if doc.Kind != Kind {
		return nil, &Error{
			Code:    "kind_unsupported",
			Message: fmt.Sprintf("kind %q is not supported, want %q", doc.Kind, Kind),
		}
	}

	name := strings.TrimSpace(doc.Metadata.Name)
	switch {
	case name == "":
		return nil, &Error{Code: "name_empty", Message: "metadata.name must not be empty"}
	case utf8.RuneCountInString(name) > maxNameLength:
		return nil, &Error{
			Code:    "name_too_long",
			Message: fmt.Sprintf("metadata.name must not exceed %d characters", maxNameLength),
		}
	}
	if doc.Metadata.Version == 0 {
		return nil, &Error{Code: "version_invalid", Message: "metadata.version must be >= 1"}
	}

	if err := checkSupported(doc.Spec); err != nil {
		return nil, err
	}

	nodes := make([]dag.Node, 0, len(doc.Spec.Nodes))
	for _, item := range doc.Spec.Nodes {
		nodes = append(nodes, dag.Node{
			ID:       strings.TrimSpace(item.ID),
			TaskType: strings.TrimSpace(item.TaskType),
			Agent:    strings.TrimSpace(item.Agent),
			Join:     item.Join,
		})
	}
	edges := make([]dag.Edge, 0, len(doc.Spec.Edges))
	for _, item := range doc.Spec.Edges {
		edges = append(edges, dag.Edge{
			From: strings.TrimSpace(item.From),
			To:   strings.TrimSpace(item.To),
		})
	}

	graph, err := dag.New(nodes, edges)
	if err != nil {
		return nil, err
	}
	return &Definition{Name: name, Version: doc.Metadata.Version, Graph: graph}, nil
}

// checkSupported 显式拒绝 v0.1 尚未实现的语义，避免静默丢弃用户意图。
func checkSupported(s spec) error {
	for _, node := range s.Nodes {
		if node.Timeout != "" {
			return &Error{
				Code:    "field_unsupported",
				Message: fmt.Sprintf("node %q timeout is not supported until v0.2", node.ID),
			}
		}
		if node.Retry != nil {
			return &Error{
				Code:    "field_unsupported",
				Message: fmt.Sprintf("node %q retry is not supported until v0.2", node.ID),
			}
		}
	}
	for _, edge := range s.Edges {
		if edge.Condition != "" {
			return &Error{
				Code:    "field_unsupported",
				Message: fmt.Sprintf("edge %q -> %q condition is not supported until v0.5", edge.From, edge.To),
			}
		}
	}
	return nil
}
