// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package workflowapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	"github.com/neopen/neoflow/internal/definition"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/statemachine"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/infrastructure/memory"
	"github.com/neopen/neoflow/internal/platform/clock"
)

const validDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: pipeline
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
    - id: b
      taskType: noop
      agent: agent-1
  edges:
    - from: START
      to: a
    - from: a
      to: b
    - from: b
      to: END
`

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
	return CreateInput{TenantID: "tenant-1", Document: []byte(validDocument)}
}

func documentWithVersion(version uint64) []byte {
	return []byte(fmt.Sprintf(`apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: pipeline
  version: %d
spec:
  nodes:
    - id: a
      taskType: noop
    - id: b
      taskType: noop
      agent: agent-1
  edges:
    - from: START
      to: a
    - from: a
      to: b
    - from: b
      to: END
`, version))
}

func loadDefinition(t *testing.T, store *memory.Store, workflowID string, version uint64) (ports.Definition, error) {
	t.Helper()
	var result ports.Definition
	err := store.WithinTx(context.Background(), func(ctx context.Context, tx ports.Store) error {
		item, err := tx.Definitions().Get(ctx, workflowID, version)
		if err != nil {
			return err
		}
		result = item
		return nil
	})
	return result, err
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
	if item.Name != "pipeline" || item.DefinitionVersion != "1" {
		t.Errorf("workflow must derive name/version from definition: %+v", item)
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

func TestCreatePersistsDefinition(t *testing.T) {
	service, store, _, _ := newTestService(t)

	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	snapshot, err := loadDefinition(t, store, item.ID, 1)
	if err != nil {
		t.Fatalf("Definitions().Get() error = %v", err)
	}
	if snapshot.Name != "pipeline" || snapshot.WorkflowID != item.ID || snapshot.Version != 1 {
		t.Errorf("unexpected definition: %+v", snapshot)
	}
	if len(snapshot.Nodes) != 2 || snapshot.Nodes[1].Agent != "agent-1" {
		t.Errorf("unexpected nodes: %+v", snapshot.Nodes)
	}
	if snapshot.Nodes[0].Join != dag.JoinAll {
		t.Errorf("join = %q, want %q", snapshot.Nodes[0].Join, dag.JoinAll)
	}
	if len(snapshot.Edges) != 3 {
		t.Errorf("edges = %+v, want 3", snapshot.Edges)
	}
}

func TestCreateRejectsInvalidDefinition(t *testing.T) {
	cases := []struct {
		name     string
		document string
		check    func(t *testing.T, err error)
	}{
		{
			name: "missing name",
			document: `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  version: 1
spec:
  nodes: []
  edges: []
`,
			check: func(t *testing.T, err error) {
				var definitionErr *definition.Error
				if !errors.As(err, &definitionErr) || definitionErr.Code != "name_empty" {
					t.Fatalf("error = %v, want definition code name_empty", err)
				}
			},
		},
		{
			name: "cyclic graph",
			document: `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: cycle
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
    - id: b
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: b
    - from: b
      to: a
`,
			check: func(t *testing.T, err error) {
				var validationErr *dag.ValidationError
				if !errors.As(err, &validationErr) || !hasIssue(validationErr, "cycle_detected") {
					t.Fatalf("error = %v, want DAG cycle_detected", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			service, store, _, ids := newTestService(t)

			_, err := service.Create(context.Background(), CreateInput{TenantID: "tenant-1", Document: []byte(tc.document)})
			tc.check(t, err)
			if ids.next != 0 {
				t.Errorf("ids generated before validation: %d", ids.next)
			}
			if len(store.OutboxMessages()) != 0 {
				t.Error("no event should be written for invalid definition")
			}
			if _, err := loadDefinition(t, store, "id-1", 1); !errors.Is(err, ports.ErrNotFound) {
				t.Errorf("definition persisted for invalid input: %v", err)
			}
		})
	}
}

func hasIssue(err *dag.ValidationError, code string) bool {
	for _, issue := range err.Issues {
		if issue.Code == code {
			return true
		}
	}
	return false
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

func TestGetDefinition(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	snapshot, err := service.GetDefinition(context.Background(), "tenant-1", item.ID, 1)
	if err != nil {
		t.Fatalf("GetDefinition() error = %v", err)
	}
	if snapshot.Name != "pipeline" || snapshot.Version != 1 || len(snapshot.Nodes) != 2 || len(snapshot.Edges) != 3 {
		t.Fatalf("unexpected definition: %+v", snapshot)
	}
}

func TestGetDefinitionView(t *testing.T) {
	service, _, fakeClock, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	fakeClock.Advance(time.Minute)
	if _, err := service.PublishDefinition(context.Background(), "tenant-1", item.ID, documentWithVersion(2)); err != nil {
		t.Fatalf("PublishDefinition() error = %v", err)
	}

	view, err := service.GetDefinitionView(context.Background(), "tenant-1", item.ID)
	if err != nil {
		t.Fatalf("GetDefinitionView() error = %v", err)
	}
	if view.Workflow.DefinitionVersion != "2" || view.Definition.Version != 2 {
		t.Fatalf("summary and definition versions diverge: %+v / %+v", view.Workflow, view.Definition)
	}
	if view.Definition.Name != view.Workflow.Name || len(view.Definition.Nodes) != 2 {
		t.Fatalf("unexpected definition: %+v", view.Definition)
	}

	if _, err := service.GetDefinitionView(context.Background(), "tenant-2", item.ID); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant error = %v, want ErrNotFound", err)
	}
}

func TestGetDefinitionEnforcesTenantIsolation(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, err := service.GetDefinition(context.Background(), "tenant-2", item.ID, 1); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound", err)
	}
}

func TestGetDefinitionRejectsMissingVersion(t *testing.T) {
	service, _, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, err := service.GetDefinition(context.Background(), "tenant-1", item.ID, 2); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound", err)
	}
}

func TestPublishDefinition(t *testing.T) {
	service, store, fakeClock, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	fakeClock.Advance(time.Minute)

	updated, err := service.PublishDefinition(context.Background(), "tenant-1", item.ID, documentWithVersion(2))
	if err != nil {
		t.Fatalf("PublishDefinition() error = %v", err)
	}
	if updated.DefinitionVersion != "2" || updated.Revision != 3 {
		t.Errorf("unexpected workflow after publish: %+v", updated)
	}

	latest, err := loadDefinition(t, store, item.ID, 2)
	if err != nil {
		t.Fatalf("load v2 error = %v", err)
	}
	if latest.Name != "pipeline" || len(latest.Nodes) != 2 {
		t.Errorf("unexpected v2 definition: %+v", latest)
	}
	if _, err := loadDefinition(t, store, item.ID, 1); err != nil {
		t.Errorf("v1 must remain readable: %v", err)
	}
	if len(store.OutboxMessages()) != 1 {
		t.Errorf("publish must not emit lifecycle event, outbox = %d", len(store.OutboxMessages()))
	}
}

func TestPublishDefinitionRejectsStaleVersion(t *testing.T) {
	service, store, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	_, err = service.PublishDefinition(context.Background(), "tenant-1", item.ID, documentWithVersion(1))
	if !errors.Is(err, ErrDefinitionVersionNotAdvanced) {
		t.Fatalf("error = %v, want ErrDefinitionVersionNotAdvanced", err)
	}

	reloaded, err := service.Get(context.Background(), "tenant-1", item.ID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if reloaded.DefinitionVersion != "1" || reloaded.Revision != 2 {
		t.Errorf("workflow changed on rejected publish: %+v", reloaded)
	}
	if _, err := loadDefinition(t, store, item.ID, 1); err != nil {
		t.Errorf("v1 must remain readable: %v", err)
	}
}

func TestPublishDefinitionRejectsNameMismatch(t *testing.T) {
	service, store, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	document := []byte(`apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: other
  version: 2
spec:
  nodes:
    - id: a
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: END
`)
	if _, err := service.PublishDefinition(context.Background(), "tenant-1", item.ID, document); !errors.Is(err, ErrDefinitionNameMismatch) {
		t.Fatalf("error = %v, want ErrDefinitionNameMismatch", err)
	}
	if _, err := loadDefinition(t, store, item.ID, 2); !errors.Is(err, ports.ErrNotFound) {
		t.Errorf("v2 must not be persisted, error = %v", err)
	}
}

func TestPublishDefinitionRejectsRunningWorkflow(t *testing.T) {
	service, store, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := service.Start(context.Background(), "tenant-1", item.ID); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	if _, err := service.PublishDefinition(context.Background(), "tenant-1", item.ID, documentWithVersion(2)); err == nil {
		t.Fatal("expected error publishing while running")
	}

	reloaded, err := service.Get(context.Background(), "tenant-1", item.ID)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if reloaded.DefinitionVersion != "1" || reloaded.Revision != 3 {
		t.Errorf("workflow changed on rejected publish: %+v", reloaded)
	}
	if _, err := loadDefinition(t, store, item.ID, 2); !errors.Is(err, ports.ErrNotFound) {
		t.Errorf("v2 must not be persisted, error = %v", err)
	}
}

func TestPublishDefinitionEnforcesTenantIsolation(t *testing.T) {
	service, store, _, _ := newTestService(t)
	item, err := service.Create(context.Background(), validInput())
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	if _, err := service.PublishDefinition(context.Background(), "tenant-2", item.ID, documentWithVersion(2)); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("error = %v, want ErrNotFound", err)
	}
	if _, err := loadDefinition(t, store, item.ID, 2); !errors.Is(err, ports.ErrNotFound) {
		t.Errorf("v2 must not be persisted, error = %v", err)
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
