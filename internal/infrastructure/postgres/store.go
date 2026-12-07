// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/neopen/neoflow/internal/application/ports"
)

const (
	uniqueViolationCode     = "23505"
	foreignKeyViolationCode = "23503"
)

// Transactor 以单个数据库事务执行用例；提交前状态对外不可见。
type Transactor struct {
	pool *pgxpool.Pool
}

// NewTransactor 包装连接池为事务执行器。
func NewTransactor(pool *pgxpool.Pool) *Transactor { return &Transactor{pool: pool} }

// WithinTx 在事务中运行回调；回调出错或提交失败时整体回滚。
func (t *Transactor) WithinTx(ctx context.Context, fn func(ctx context.Context, store ports.Store) error) error {
	tx, err := t.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	// 提交成功后的回滚是空操作，用于兜底未显式回滚的路径。
	defer func() { _ = tx.Rollback(ctx) }()

	if err := fn(ctx, &store{tx: tx}); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// querier 是事务内仓储可用到的最小查询接口。
type querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type store struct {
	tx pgx.Tx
}

func (s *store) Workflows() ports.WorkflowRepository     { return &workflowRepository{query: s.tx} }
func (s *store) Definitions() ports.DefinitionRepository { return &definitionRepository{query: s.tx} }
func (s *store) Outbox() ports.OutboxRepository          { return &outboxRepository{query: s.tx} }
func (s *store) Workers() ports.WorkerRepository         { return &workerRepository{query: s.tx} }
func (s *store) Inbox() ports.InboxRepository            { return &inboxRepository{query: s.tx} }
func (s *store) Runs() ports.RunRepository               { return &runRepository{query: s.tx} }
func (s *store) Nodes() ports.NodeExecutionRepository    { return &nodeExecutionRepository{query: s.tx} }
func (s *store) Assignments() ports.AssignmentRepository { return &assignmentRepository{query: s.tx} }
func (s *store) Controls() ports.ControlRepository       { return &controlRepository{query: s.tx} }
func (s *store) Checkpoints() ports.CheckpointRepository { return &checkpointRepository{query: s.tx} }
func (s *store) Recoveries() ports.RecoveryRepository    { return &recoveryRepository{query: s.tx} }
func (s *store) Renewals() ports.LeaseRenewalRepository  { return &leaseRenewalRepository{query: s.tx} }
func (s *store) FencingTokens() ports.FencingTokenRepository {
	return &fencingTokenRepository{query: s.tx}
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolationCode
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == foreignKeyViolationCode
}
