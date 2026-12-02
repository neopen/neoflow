// Package memory 提供仅用于测试与本地开发的非持久化适配器。
package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/workflow"
)

// Store 是仅用于测试与本地开发的非持久化适配器，不能作为生产权威存储。
// WithinTx 通过快照提交模拟事务语义，不支持嵌套调用。
type Store struct {
	mu    sync.RWMutex
	state *state
}

type state struct {
	workflows   map[string]*workflow.Workflow
	definitions map[string]ports.Definition
	outbox      []ports.OutboxMessage
}

// NewStore 创建空的内存存储。
func NewStore() *Store {
	return &Store{state: &state{
		workflows:   make(map[string]*workflow.Workflow),
		definitions: make(map[string]ports.Definition),
	}}
}

// WithinTx 在快照副本上执行回调，成功后才替换当前状态。
func (s *Store) WithinTx(ctx context.Context, fn func(ctx context.Context, store ports.Store) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	staged := &state{
		workflows:   cloneWorkflows(s.state.workflows),
		definitions: cloneDefinitions(s.state.definitions),
		outbox:      append([]ports.OutboxMessage(nil), s.state.outbox...),
	}
	if err := fn(ctx, transaction{state: staged}); err != nil {
		return err
	}
	s.state = staged
	return nil
}

// OutboxMessages 返回已提交事件的副本，供测试与调试使用。
func (s *Store) OutboxMessages() []ports.OutboxMessage {
	s.mu.RLock()
	defer s.mu.RUnlock()

	messages := make([]ports.OutboxMessage, len(s.state.outbox))
	for i, message := range s.state.outbox {
		message.Payload = append(json.RawMessage(nil), message.Payload...)
		messages[i] = message
	}
	return messages
}

type transaction struct {
	state *state
}

func (t transaction) Workflows() ports.WorkflowRepository     { return workflowRepository(t) }
func (t transaction) Definitions() ports.DefinitionRepository { return definitionRepository(t) }
func (t transaction) Outbox() ports.OutboxRepository          { return outboxRepository(t) }

type workflowRepository struct {
	state *state
}

func (r workflowRepository) Create(_ context.Context, item *workflow.Workflow) error {
	key := workflowKey(item.TenantID, item.ID)
	if _, exists := r.state.workflows[key]; exists {
		return fmt.Errorf("%w: %s", ports.ErrAlreadyExists, item.ID)
	}
	r.state.workflows[key] = item.Clone()
	return nil
}

func (r workflowRepository) Get(_ context.Context, tenantID, workflowID string) (*workflow.Workflow, error) {
	item, exists := r.state.workflows[workflowKey(tenantID, workflowID)]
	if !exists {
		return nil, fmt.Errorf("%w: %s", ports.ErrNotFound, workflowID)
	}
	return item.Clone(), nil
}

func (r workflowRepository) Update(_ context.Context, item *workflow.Workflow, expectedRevision uint64) error {
	key := workflowKey(item.TenantID, item.ID)
	existing, exists := r.state.workflows[key]
	if !exists {
		return fmt.Errorf("%w: %s", ports.ErrNotFound, item.ID)
	}
	if existing.Revision != expectedRevision {
		return fmt.Errorf("%w: expected revision %d, current %d", ports.ErrRevisionConflict, expectedRevision, existing.Revision)
	}
	r.state.workflows[key] = item.Clone()
	return nil
}

type definitionRepository struct {
	state *state
}

func (r definitionRepository) Create(_ context.Context, item ports.Definition) error {
	key := definitionKey(item.WorkflowID, item.Version)
	if _, exists := r.state.definitions[key]; exists {
		return fmt.Errorf("%w: %s v%d", ports.ErrAlreadyExists, item.WorkflowID, item.Version)
	}
	r.state.definitions[key] = cloneDefinition(item)
	return nil
}

func (r definitionRepository) Get(_ context.Context, workflowID string, version uint64) (ports.Definition, error) {
	item, exists := r.state.definitions[definitionKey(workflowID, version)]
	if !exists {
		return ports.Definition{}, fmt.Errorf("%w: %s v%d", ports.ErrNotFound, workflowID, version)
	}
	return cloneDefinition(item), nil
}

type outboxRepository struct {
	state *state
}

func (r outboxRepository) Append(_ context.Context, message ports.OutboxMessage) error {
	message.Payload = append(json.RawMessage(nil), message.Payload...)
	r.state.outbox = append(r.state.outbox, message)
	return nil
}

func workflowKey(tenantID, workflowID string) string {
	return tenantID + "\x00" + workflowID
}

func definitionKey(workflowID string, version uint64) string {
	return workflowID + "\x00" + strconv.FormatUint(version, 10)
}

func cloneDefinition(item ports.Definition) ports.Definition {
	item.Nodes = append([]dag.Node(nil), item.Nodes...)
	item.Edges = append([]dag.Edge(nil), item.Edges...)
	return item
}

func cloneDefinitions(source map[string]ports.Definition) map[string]ports.Definition {
	cloned := make(map[string]ports.Definition, len(source))
	for key, item := range source {
		cloned[key] = cloneDefinition(item)
	}
	return cloned
}

func cloneWorkflows(source map[string]*workflow.Workflow) map[string]*workflow.Workflow {
	cloned := make(map[string]*workflow.Workflow, len(source))
	for key, item := range source {
		cloned[key] = item.Clone()
	}
	return cloned
}
