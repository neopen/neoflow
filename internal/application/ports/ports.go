// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package ports 定义应用层依赖的端口，隔离领域与具体存储、时钟和标识实现。
package ports

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/neopen/neoflow/internal/domain/assignment"
	"github.com/neopen/neoflow/internal/domain/control"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

var (
	// ErrNotFound 表示聚合不存在或不属于当前租户。
	ErrNotFound = errors.New("ports: not found")
	// ErrAlreadyExists 表示唯一键冲突。
	ErrAlreadyExists = errors.New("ports: already exists")
	// ErrRevisionConflict 表示乐观锁版本不匹配。
	ErrRevisionConflict = errors.New("ports: revision conflict")
)

// Store 暴露一次事务内可用的仓储集合。
type Store interface {
	Workflows() WorkflowRepository
	Definitions() DefinitionRepository
	Outbox() OutboxRepository
	Workers() WorkerRepository
	Inbox() InboxRepository
	Runs() RunRepository
	Nodes() NodeExecutionRepository
	Assignments() AssignmentRepository
	FencingTokens() FencingTokenRepository
	Controls() ControlRepository
	Checkpoints() CheckpointRepository
	Recoveries() RecoveryRepository
	Renewals() LeaseRenewalRepository
}

// WorkflowRepository 持久化 Workflow 聚合，并按租户隔离查询。
type WorkflowRepository interface {
	Create(ctx context.Context, item *workflow.Workflow) error
	Get(ctx context.Context, tenantID, workflowID string) (*workflow.Workflow, error)
	Update(ctx context.Context, item *workflow.Workflow, expectedRevision uint64) error
}

// Definition 是不可变的工作流定义版本快照。
type Definition struct {
	ID         string
	WorkflowID string
	Version    uint64
	Name       string
	Nodes      []dag.Node
	Edges      []dag.Edge
	CreatedAt  time.Time
}

// DefinitionRepository 以不可变方式持久化定义版本：只允许新增与读取。
type DefinitionRepository interface {
	Create(ctx context.Context, item Definition) error
	Get(ctx context.Context, workflowID string, version uint64) (Definition, error)
}

// OutboxMessage 是待投递的可靠事件，与业务状态同事务写入。
type OutboxMessage struct {
	ID             string
	Type           string
	Topic          string
	SubjectType    string
	SubjectID      string
	OccurredAt     time.Time
	Payload        json.RawMessage
	Attempts       int
	NextAttemptAt  *time.Time
	LastError      string
	DeadLetteredAt *time.Time
}

// OutboxRepository 追加待投递事件，写入必须与业务更新同事务。
type OutboxRepository interface {
	Append(ctx context.Context, message OutboxMessage) error
	ListDue(ctx context.Context, now time.Time, limit int) ([]OutboxMessage, error)
	MarkPublished(ctx context.Context, id string, publishedAt time.Time) error
	MarkRetry(ctx context.Context, id string, attempts int, nextAttemptAt time.Time, lastError string) error
	MarkDeadLettered(ctx context.Context, id string, attempts int, lastError string, at time.Time) error
	ListDeadLettered(ctx context.Context, limit int) ([]OutboxMessage, error)
	RequeueDeadLettered(ctx context.Context, ids []string, now time.Time) (int, error)
}

// WorkerRepository 持久化 NeoTask 运行时实例，按实例标识隔离查询。
type WorkerRepository interface {
	Create(ctx context.Context, item *registry.WorkerInstance) error
	Get(ctx context.Context, workerInstanceID string) (*registry.WorkerInstance, error)
	GetByRegistration(ctx context.Context, registrationID string) (*registry.WorkerInstance, error)
	Update(ctx context.Context, item *registry.WorkerInstance, expectedRevision uint64) error
	ListActive(ctx context.Context, now time.Time, limit int) ([]*registry.WorkerInstance, error)
	ListExpiredActive(ctx context.Context, now time.Time, limit int) ([]*registry.WorkerInstance, error)
}

// InboxRepository 记录已成功处理的消息，用于至少一次投递下的幂等去重。
type InboxRepository interface {
	Seen(ctx context.Context, messageID string) (bool, error)
	MarkProcessed(ctx context.Context, messageID string) error
}

// RunRepository 持久化工作流运行，并按租户与工作流隔离查询。
type RunRepository interface {
	Create(ctx context.Context, item *execution.Run) error
	Get(ctx context.Context, tenantID, workflowID, runID string) (*execution.Run, error)
	GetByID(ctx context.Context, runID string) (*execution.Run, error)
	GetActive(ctx context.Context, tenantID, workflowID string) (*execution.Run, error)
	Update(ctx context.Context, item *execution.Run, expectedRevision uint64) error
	List(ctx context.Context, tenantID, workflowID string, limit int) ([]*execution.Run, error)
}

// NodeExecutionRepository 持久化一次运行内的节点执行状态。
type NodeExecutionRepository interface {
	CreateMany(ctx context.Context, items []*execution.NodeExecution) error
	Get(ctx context.Context, id string) (*execution.NodeExecution, error)
	ListByRun(ctx context.Context, runID string) ([]*execution.NodeExecution, error)
	ListReady(ctx context.Context, now time.Time, limit int) ([]*execution.NodeExecution, error)
	ListTimedOut(ctx context.Context, now time.Time, defaultTimeout time.Duration, limit int) ([]*execution.NodeExecution, error)
	Update(ctx context.Context, item *execution.NodeExecution, expectedRevision uint64) error
}

// AssignmentRepository 持久化执行授权与租约。
type AssignmentRepository interface {
	Create(ctx context.Context, item *assignment.Assignment) error
	Get(ctx context.Context, assignmentID string) (*assignment.Assignment, error)
	GetActiveByNodeExecution(ctx context.Context, nodeExecutionID string) (*assignment.Assignment, error)
	GetByExecutionID(ctx context.Context, executionID string) (*assignment.Assignment, error)
	ListActiveByRun(ctx context.Context, runID string) ([]*assignment.Assignment, error)
	ListPendingExpired(ctx context.Context, now time.Time, limit int) ([]*assignment.Assignment, error)
	ListAcceptedLeaseExpired(ctx context.Context, now time.Time, limit int) ([]*assignment.Assignment, error)
	ListAcceptedByWorkerInstance(ctx context.Context, workerInstanceID string) ([]*assignment.Assignment, error)
	ListPendingByWorkerInstance(ctx context.Context, workerInstanceID string) ([]*assignment.Assignment, error)
	CountActiveByWorker(ctx context.Context, workerInstanceID string) (int, error)
	Update(ctx context.Context, item *assignment.Assignment, expectedRevision uint64) error
}

// FencingTokenRepository 以数据库原子自增发放节点执行代际。
type FencingTokenRepository interface {
	Next(ctx context.Context, scopeID string) (int64, error)
}

// ControlRepository 持久化控制命令的 ACK/结果状态。
type ControlRepository interface {
	Create(ctx context.Context, item *control.Request) error
	Get(ctx context.Context, controlID string) (*control.Request, error)
	ListByRun(ctx context.Context, runID string) ([]*control.Request, error)
	ListOverdue(ctx context.Context, now time.Time, limit int) ([]*control.Request, error)
	Update(ctx context.Context, item *control.Request, expectedRevision uint64) error
}

// CheckpointRepository 持久化执行面检查点引用及其生命周期状态。
type CheckpointRepository interface {
	Create(ctx context.Context, item *recovery.Checkpoint) error
	Get(ctx context.Context, checkpointID string) (*recovery.Checkpoint, error)
	LatestByExecution(ctx context.Context, executionID string) (*recovery.Checkpoint, error)
	LatestByNodeExecution(ctx context.Context, nodeExecutionID string) (*recovery.Checkpoint, error)
	ListActive(ctx context.Context, limit int) ([]*recovery.Checkpoint, error)
	SupersedeActiveByNodeExecution(ctx context.Context, nodeExecutionID, supersededBy string, now time.Time) error
	Expire(ctx context.Context, checkpointID string, now time.Time) error
}

// RecoveryRepository 持久化恢复决策审计记录，按 request_id 幂等。
type RecoveryRepository interface {
	Create(ctx context.Context, item *recovery.Record) error
	Get(ctx context.Context, recoveryID string) (*recovery.Record, error)
	GetByRequestID(ctx context.Context, requestID string) (*recovery.Record, error)
	ListByRun(ctx context.Context, runID string) ([]*recovery.Record, error)
	HasOpenManualByNodeExecution(ctx context.Context, nodeExecutionID string) (bool, error)
	Update(ctx context.Context, item *recovery.Record, expectedRevision uint64) error
}

// LeaseRenewalRepository 持久化租约续期请求与响应，按 renewal_id 幂等。
type LeaseRenewalRepository interface {
	Create(ctx context.Context, item *assignment.Renewal) error
	Get(ctx context.Context, renewalID string) (*assignment.Renewal, error)
}

// Transactor 在单个数据库事务中执行回调；实现不得支持嵌套调用。
type Transactor interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context, store Store) error) error
}

// IDGenerator 生成全局唯一标识，生产实现使用 UUIDv7。
type IDGenerator interface {
	New() (string, error)
}

// Clock 提供当前时间，生产实现返回 UTC。
type Clock interface {
	Now() time.Time
}
