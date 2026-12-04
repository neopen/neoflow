// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/dag"
)

type definitionRepository struct {
	query querier
}

func (r *definitionRepository) Create(ctx context.Context, item ports.Definition) error {
	_, err := r.query.Exec(ctx,
		`INSERT INTO workflow_versions (id, workflow_id, version, name, created_at)
		 VALUES ($1, $2, $3, $4, $5)`,
		item.ID, item.WorkflowID, item.Version, item.Name, item.CreatedAt)
	if err != nil {
		switch {
		case isUniqueViolation(err):
			return fmt.Errorf("%w: %s v%d", ports.ErrAlreadyExists, item.WorkflowID, item.Version)
		case isForeignKeyViolation(err):
			return fmt.Errorf("%w: %s", ports.ErrNotFound, item.WorkflowID)
		}
		return fmt.Errorf("insert workflow version %s v%d: %w", item.WorkflowID, item.Version, err)
	}

	for _, node := range item.Nodes {
		join := node.Join
		if join == "" {
			join = dag.JoinAll
		}
		maxAttempts := node.MaxAttempts
		if maxAttempts == 0 {
			maxAttempts = dag.DefaultMaxAttempts
		}
		policy, err := encodeSandboxPolicy(node.SandboxPolicy)
		if err != nil {
			return fmt.Errorf("insert node %s of %s v%d: %w", node.ID, item.WorkflowID, item.Version, err)
		}
		if _, err := r.query.Exec(ctx,
			`INSERT INTO workflow_nodes
				(workflow_version_id, node_id, task_type, agent, execution_trust, sandbox_policy,
				 priority, timeout_ms, max_attempts, retry_backoff_ms, join_policy)
			 VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6, $7, $8, $9, $10, $11)`,
			item.ID, node.ID, node.TaskType, node.Agent, nullableTrust(node.ExecutionTrust), policy,
			node.Priority, node.Timeout.Milliseconds(), maxAttempts,
			node.RetryBackoff.Milliseconds(), string(join)); err != nil {
			return fmt.Errorf("insert node %s of %s v%d: %w", node.ID, item.WorkflowID, item.Version, err)
		}
	}

	for _, edge := range item.Edges {
		if _, err := r.query.Exec(ctx,
			`INSERT INTO node_dependencies (workflow_version_id, from_node_id, to_node_id)
			 VALUES ($1, $2, $3)`,
			item.ID, edge.From, edge.To); err != nil {
			return fmt.Errorf("insert dependency %s -> %s of %s v%d: %w",
				edge.From, edge.To, item.WorkflowID, item.Version, err)
		}
	}
	return nil
}

func (r *definitionRepository) Get(ctx context.Context, workflowID string, version uint64) (ports.Definition, error) {
	var (
		item     ports.Definition
		versionN int64
	)
	err := r.query.QueryRow(ctx,
		`SELECT id, workflow_id, version, name, created_at
		 FROM workflow_versions WHERE workflow_id = $1 AND version = $2`, workflowID, version).
		Scan(&item.ID, &item.WorkflowID, &versionN, &item.Name, &item.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ports.Definition{}, fmt.Errorf("%w: %s v%d", ports.ErrNotFound, workflowID, version)
		}
		return ports.Definition{}, fmt.Errorf("query workflow version %s v%d: %w", workflowID, version, err)
	}
	if versionN <= 0 {
		return ports.Definition{}, fmt.Errorf("workflow version %s v%d: invalid persisted version %d", workflowID, version, versionN)
	}
	item.Version = uint64(versionN)

	nodes, err := r.loadNodes(ctx, item.ID)
	if err != nil {
		return ports.Definition{}, err
	}
	item.Nodes = nodes

	edges, err := r.loadEdges(ctx, item.ID)
	if err != nil {
		return ports.Definition{}, err
	}
	item.Edges = edges
	return item, nil
}

func (r *definitionRepository) loadNodes(ctx context.Context, versionID string) ([]dag.Node, error) {
	rows, err := r.query.Query(ctx,
		`SELECT node_id, task_type, COALESCE(agent, ''), execution_trust, sandbox_policy,
		        priority, timeout_ms, max_attempts, retry_backoff_ms, join_policy
		 FROM workflow_nodes WHERE workflow_version_id = $1 ORDER BY node_id`, versionID)
	if err != nil {
		return nil, fmt.Errorf("query nodes of version %s: %w", versionID, err)
	}
	defer rows.Close()

	nodes := make([]dag.Node, 0, 8)
	for rows.Next() {
		var (
			node           dag.Node
			trust          *string
			policy         *[]byte
			timeoutMS      int64
			maxAttempts    int
			retryBackoffMS int64
			join           string
		)
		if err := rows.Scan(&node.ID, &node.TaskType, &node.Agent, &trust, &policy,
			&node.Priority, &timeoutMS, &maxAttempts, &retryBackoffMS, &join); err != nil {
			return nil, fmt.Errorf("scan node of version %s: %w", versionID, err)
		}
		node.Timeout = time.Duration(timeoutMS) * time.Millisecond
		node.MaxAttempts = maxAttempts
		node.RetryBackoff = time.Duration(retryBackoffMS) * time.Millisecond
		node.ExecutionTrust = decodeTrust(trust)
		if policy != nil {
			decoded, err := decodeSandboxPolicy(*policy)
			if err != nil {
				return nil, fmt.Errorf("node %s of version %s: %w", node.ID, versionID, err)
			}
			node.SandboxPolicy = decoded
		}
		node.Join = dag.JoinPolicy(join)
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate nodes of version %s: %w", versionID, err)
	}
	return nodes, nil
}

func (r *definitionRepository) loadEdges(ctx context.Context, versionID string) ([]dag.Edge, error) {
	rows, err := r.query.Query(ctx,
		`SELECT from_node_id, to_node_id
		 FROM node_dependencies WHERE workflow_version_id = $1
		 ORDER BY from_node_id, to_node_id`, versionID)
	if err != nil {
		return nil, fmt.Errorf("query dependencies of version %s: %w", versionID, err)
	}
	defer rows.Close()

	edges := make([]dag.Edge, 0, 8)
	for rows.Next() {
		var edge dag.Edge
		if err := rows.Scan(&edge.From, &edge.To); err != nil {
			return nil, fmt.Errorf("scan dependency of version %s: %w", versionID, err)
		}
		edges = append(edges, edge)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dependencies of version %s: %w", versionID, err)
	}
	return edges, nil
}
