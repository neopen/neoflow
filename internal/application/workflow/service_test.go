package workflowapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/domain/statemachine"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
)

type sequentialIDs struct {
	next int
	err  error
}

func (g *sequentialIDs) New() (string, error) {
	if g.err != nil {
		return "", g.err
	}
	g.next++
	return fmt.Sprintf("id-%d", g.next), nil
}

var serviceNow = time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)

func newTestService(t *testing.T) (*Service, *memory.Store, *clock.Fake, *sequentialIDs) {
	t.Helper()
	store := memory.NewStore()
	fakeClock := clock.NewFake(serviceNow)
	ids := &sequentialIDs{}
	service, err := NewService(store, ids, fakeClock)
	if err != nil {
		t.Fatalf("NewService() error = %v", err)
	}
	return service, store, fakeClock, ids
}

func validInput() CreateInput {
	return CreateInput{TenantID: "tenant-1", Name: "pipeline", DefinitionVersion: "1.0.0"}
}

func TestCreate(t *testing.T) {
	service, store, _, _ := newTestService(t)

	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if item.Status != workflow.StatusReady || item.Revision != 2 {
		t.Errorf("unexpected workflow: %+v", item)
	}

	messages := store.OutboxMessages()
	if len(messages) != 1 {
		t.Fatalf("outbox = %d messages, want 1", len(messages))
	}
	if messages[0].Type != EventWorkflowCreated || messages[0].SubjectID != item.ID {
		t.Errorf("unexpected event: %+v", messages[0])
	}
	var payload struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
	}
	if err := json.Unmarshal(messages[0].Payload, &payload); err != nil {
		t.Fatalf("invalid payload: %v", err)
	}
	if payload.WorkflowID != item.ID || payload.Status != string(workflow.StatusReady) {
		t.Errorf("unexpected payload: %+v", payload)
	}
}

func TestCreateRejectsInvalidInput(t *testing.T) {
	service, store, _, _ := newTestService(t)

	_, err := service.Create(context.Background(), CreateInput{TenantID: "tenant-1", DefinitionVersion: "1.0.0"})
	if err == nil || !strings.Contains(err.Error(), "name must not be empty") {
		t.Fatalf("error = %v, want name validation", err)
	}
	if len(store.OutboxMessages()) != 0 {
		t.Error("no event should be written for invalid input")
	}
}

func TestCreatePropagatesIDFailure(t *testing.T) {
	service, _, _, ids := newTestService(t)
	ids.err = errors.New("entropy unavailable")

	if _, err := service.Create(context.Background(), validInput()); err == nil {
		t.Fatal("expected error when id generation fails")
	}
}

func TestGetEnforcesTenantIsolation(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, err := service.Get(context.Background(), "tenant-2", item.ID); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound", err)
	}
}

func TestStartWorkflow(t *testing.T) {
	service, store, fakeClock, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	fakeClock.Advance(time.Minute)

	started, err := service.Start(context.Background(), "tenant-1", item.ID)
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if started.Status != workflow.StatusRunning || started.Revision != 3 {
		t.Errorf("unexpected workflow: %+v", started)
	}
	if len(store.OutboxMessages()) != 2 {
		t.Errorf("outbox = %d messages, want 2", len(store.OutboxMessages()))
	}
}

func TestStartTwiceIsRejected(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := service.Start(context.Background(), "tenant-1", item.ID); err != nil {
		t.Fatalf("first Start() error = %v", err)
	}

	_, err = service.Start(context.Background(), "tenant-1", item.ID)
	var transitionErr *statemachine.InvalidTransitionError
	if !errors.As(err, &transitionErr) {
		t.Fatalf("error = %v, want InvalidTransitionError", err)
	}

	reloaded, err := service.Get(context.Background(), "tenant-1", item.ID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if reloaded.Status != workflow.StatusRunning || reloaded.Revision != 3 {
		t.Errorf("failed transition must not persist: %+v", reloaded)
	}
}

func TestCancelFromReady(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	cancelled, err := service.Cancel(context.Background(), "tenant-1", item.ID)
	if err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if cancelled.Status != workflow.StatusCancelled || !cancelled.Status.Terminal() {
		t.Errorf("unexpected workflow: %+v", cancelled)
	}
}

func TestCancelRunningRequiresControlFlow(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := service.Start(context.Background(), "tenant-1", item.ID); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	_, err = service.Cancel(context.Background(), "tenant-1", item.ID)
	var transitionErr *statemachine.InvalidTransitionError
	if !errors.As(err, &transitionErr) {
		t.Fatalf("error = %v, want InvalidTransitionError", err)
	}
}

func TestNewServiceRequiresDependencies(t *testing.T) {
	if _, err := NewService(nil, nil, nil); err == nil {
		t.Fatal("expected error for nil dependencies")
	}
}
