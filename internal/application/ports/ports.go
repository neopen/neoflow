// Package ports 定义应用层依赖的端口，隔离领域与具体存储、时钟和标识实现。
package ports

import (
	"context"
	"encoding/json"
	"errors"
	"time"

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
	Outbox() OutboxRepository
}

// WorkflowRepository 持久化 Workflow 聚合，并按租户隔离查询。
type WorkflowRepository interface {
	Create(ctx context.Context, item *workflow.Workflow) error
	Get(ctx context.Context, tenantID, workflowID string) (*workflow.Workflow, error)
	Update(ctx context.Context, item *workflow.Workflow, expectedRevision uint64) error
}

// OutboxMessage 是待投递的可靠事件，与业务状态同事务写入。
type OutboxMessage struct {
	ID          string
	Type        string
	SubjectType string
	SubjectID   string
	OccurredAt  time.Time
	Payload     json.RawMessage
}

// OutboxRepository 追加待投递事件，写入必须与业务更新同事务。
type OutboxRepository interface {
	Append(ctx context.Context, message OutboxMessage) error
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
