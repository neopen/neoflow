// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/definition"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/domain/statemachine"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/health"
	"github.com/neopen/neoflow/internal/version"
)

const apiTenant = "tenant-1"

var apiNow = time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

const apiValidDocument = `apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: pipeline
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
  edges:
    - from: START
      to: a
    - from: a
      to: END
`

type stubWorkflowService struct {
	createInput   workflowapp.CreateInput
	createResult  *workflow.Workflow
	createErr     error
	getTenant     string
	getWorkflowID string
	getResult     workflowapp.DefinitionView
	getErr        error
	publishTenant string
	publishID     string
	publishDoc    []byte
	publishResult *workflow.Workflow
	publishErr    error
}

func (s *stubWorkflowService) Create(_ context.Context, input workflowapp.CreateInput) (*workflow.Workflow, error) {
	s.createInput = input
	return s.createResult, s.createErr
}

func (s *stubWorkflowService) GetDefinitionView(_ context.Context, tenantID, workflowID string) (workflowapp.DefinitionView, error) {
	s.getTenant = tenantID
	s.getWorkflowID = workflowID
	return s.getResult, s.getErr
}

func (s *stubWorkflowService) PublishDefinition(_ context.Context, tenantID, workflowID string, document []byte) (*workflow.Workflow, error) {
	s.publishTenant = tenantID
	s.publishID = workflowID
	s.publishDoc = document
	return s.publishResult, s.publishErr
}

func sampleWorkflow() *workflow.Workflow {
	return &workflow.Workflow{
		ID:                "wf-1",
		TenantID:          apiTenant,
		Name:              "pipeline",
		DefinitionVersion: "2",
		Status:            workflow.StatusReady,
		Revision:          3,
		CreatedAt:         apiNow,
		UpdatedAt:         apiNow.Add(time.Minute),
	}
}

func sampleView() workflowapp.DefinitionView {
	return workflowapp.DefinitionView{
		Workflow: sampleWorkflow(),
		Definition: ports.Definition{
			ID:         "def-1",
			WorkflowID: "wf-1",
			Version:    2,
			Name:       "pipeline",
			Nodes: []dag.Node{
				{ID: "a", TaskType: "noop"},
				{ID: "b", TaskType: "noop", Agent: "agent-1", Join: dag.JoinAll},
			},
			Edges: []dag.Edge{
				{From: dag.StartNodeID, To: "a"},
				{From: "a", To: "b"},
				{From: "b", To: dag.EndNodeID},
			},
			CreatedAt: apiNow.Add(time.Minute),
		},
	}
}

func TestDefinitionViewIncludesSandboxFields(t *testing.T) {
	policy := &sandbox.Policy{
		IsolationLevel: sandbox.IsolationContainer,
		Network:        sandbox.NetworkPolicy{Mode: sandbox.NetworkDenyAll},
		FileSystem:     sandbox.FileSystemPolicy{Mode: sandbox.FileSystemReadOnlyInputs},
		Secrets:        sandbox.SecretsPolicy{Mode: sandbox.SecretsNone},
	}
	view := newDefinitionView(sampleWorkflow(), ports.Definition{
		Nodes: []dag.Node{{
			ID: "execute", TaskType: "code", ExecutionTrust: sandbox.Untrusted, SandboxPolicy: policy,
		}},
	})
	if len(view.Definition.Nodes) != 1 {
		t.Fatalf("nodes = %+v", view.Definition.Nodes)
	}
	node := view.Definition.Nodes[0]
	if node.ExecutionTrust != sandbox.Untrusted || node.SandboxPolicy == nil ||
		node.SandboxPolicy.IsolationLevel != sandbox.IsolationContainer {
		t.Fatalf("projected node = %+v", node)
	}
}

func newWorkflowRouter(service WorkflowService, resolver func(*http.Request) (string, error)) http.Handler {
	return NewRouter(Deps{
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Health:        health.New(time.Second),
		Version:       version.Info{Version: "test"},
		ContractCount: 97,
		Workflows:     service,
		ResolveTenant: resolver,
	})
}

func headerTenant(r *http.Request) (string, error) {
	return HeaderTenantResolver(TenantHeader)(r)
}

func doRequest(t *testing.T, handler http.Handler, method, path, body string, authenticated bool) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	request := httptest.NewRequest(method, path, reader)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	if authenticated {
		request.Header.Set(TenantHeader, apiTenant)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

func jsonBody(t *testing.T, payload map[string]string) string {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	return string(data)
}

func decodeObject(t *testing.T, recorder *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response %q: %v", recorder.Body.String(), err)
	}
	return body
}

func TestCreateWorkflow(t *testing.T) {
	service := &stubWorkflowService{createResult: sampleWorkflow()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows", jsonBody(t, map[string]string{
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get("Location"); got != "/v1/workflows/wf-1" {
		t.Errorf("Location = %q", got)
	}
	if service.createInput.TenantID != apiTenant || string(service.createInput.Document) != apiValidDocument {
		t.Errorf("unexpected create input: %+v", service.createInput)
	}
	body := decodeObject(t, recorder)
	if body["workflow_id"] != "wf-1" || body["state"] != "READY" || body["revision"] != float64(3) {
		t.Errorf("unexpected summary: %v", body)
	}
}

func TestCreateWorkflowRequiresTenant(t *testing.T) {
	service := &stubWorkflowService{createResult: sampleWorkflow()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows", jsonBody(t, map[string]string{
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), false)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", recorder.Code)
	}
	if body := decodeObject(t, recorder); body["error"].(map[string]any)["code"] != "unauthenticated" {
		t.Errorf("unexpected error body: %v", body)
	}
	if service.createInput.TenantID != "" {
		t.Error("service must not be called without tenant")
	}
}

func TestCreateWorkflowRejectsUnknownField(t *testing.T) {
	service := &stubWorkflowService{createResult: sampleWorkflow()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows",
		`{"definition_format":"yaml","definition_document":"x","tenant_id":"forged"}`, true)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.createInput.TenantID != "" {
		t.Error("unknown field must be rejected before service call")
	}
}

func TestCreateWorkflowRejectsInvalidFormat(t *testing.T) {
	service := &stubWorkflowService{createResult: sampleWorkflow()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows", jsonBody(t, map[string]string{
		"definition_format":   "json",
		"definition_document": "{}",
	}), true)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func TestCreateWorkflowMapsDefinitionError(t *testing.T) {
	service := &stubWorkflowService{createErr: fmt.Errorf("parse definition: %w", &definition.Error{Code: "yaml_invalid", Message: "bad document"})}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows", jsonBody(t, map[string]string{
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := decodeObject(t, recorder)
	if body["error"].(map[string]any)["code"] != "yaml_invalid" {
		t.Errorf("unexpected error body: %v", body)
	}
}

func TestGetWorkflowView(t *testing.T) {
	service := &stubWorkflowService{getResult: sampleView()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodGet, "/v1/workflows/wf-1", "", true)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.getTenant != apiTenant || service.getWorkflowID != "wf-1" {
		t.Errorf("unexpected service args: %q %q", service.getTenant, service.getWorkflowID)
	}
	body := decodeObject(t, recorder)
	summary := body["workflow"].(map[string]any)
	definition := body["definition"].(map[string]any)
	if summary["workflow_version"] != "2" || definition["workflow_version"] != "2" {
		t.Errorf("summary and definition versions diverge: %v / %v", summary, definition)
	}
	nodes := definition["nodes"].([]any)
	first := nodes[0].(map[string]any)
	if first["node_id"] != "a" || first["join_policy"] != "all" {
		t.Errorf("unexpected first node: %v", first)
	}
	if _, exists := first["agent"]; exists {
		t.Errorf("empty agent must be omitted: %v", first)
	}
	if len(definition["edges"].([]any)) != 3 {
		t.Errorf("unexpected edges: %v", definition["edges"])
	}
}

func TestGetWorkflowNotFound(t *testing.T) {
	service := &stubWorkflowService{getErr: fmt.Errorf("get definition view: %w", ports.ErrNotFound)}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodGet, "/v1/workflows/missing", "", true)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func TestPublishWorkflow(t *testing.T) {
	service := &stubWorkflowService{publishResult: sampleWorkflow()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/definition-versions", jsonBody(t, map[string]string{
		"workflow_id":         "wf-1",
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.publishTenant != apiTenant || service.publishID != "wf-1" {
		t.Errorf("unexpected publish args: %q %q", service.publishTenant, service.publishID)
	}
	if string(service.publishDoc) != apiValidDocument {
		t.Errorf("unexpected publish document: %s", service.publishDoc)
	}
}

func TestPublishWorkflowRejectsIDMismatch(t *testing.T) {
	service := &stubWorkflowService{publishResult: sampleWorkflow()}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/definition-versions", jsonBody(t, map[string]string{
		"workflow_id":         "wf-2",
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d", recorder.Code)
	}
	body := decodeObject(t, recorder)
	if body["error"].(map[string]any)["code"] != "workflow_id_mismatch" {
		t.Errorf("unexpected error body: %v", body)
	}
	if service.publishID != "" {
		t.Error("service must not be called on id mismatch")
	}
}

func TestPublishWorkflowMapsVersionConflict(t *testing.T) {
	service := &stubWorkflowService{publishErr: fmt.Errorf("%w: current 2, incoming 2", workflowapp.ErrDefinitionVersionNotAdvanced)}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/definition-versions", jsonBody(t, map[string]string{
		"workflow_id":         "wf-1",
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d", recorder.Code)
	}
	body := decodeObject(t, recorder)
	if body["error"].(map[string]any)["code"] != "version_conflict" {
		t.Errorf("unexpected error body: %v", body)
	}
}

func TestPublishWorkflowMapsInvalidState(t *testing.T) {
	transitionErr := workflow.StatusRunning.EnsureTransitionTo(workflow.StatusRunning)
	if transitionErr == nil {
		t.Fatal("expected invalid transition error")
	}
	var invalid *statemachine.InvalidTransitionError
	if !errors.As(transitionErr, &invalid) {
		t.Fatalf("unexpected transition error type %T", transitionErr)
	}
	service := &stubWorkflowService{publishErr: fmt.Errorf("publish definition: %w", transitionErr)}
	handler := newWorkflowRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/definition-versions", jsonBody(t, map[string]string{
		"workflow_id":         "wf-1",
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d", recorder.Code)
	}
	body := decodeObject(t, recorder)
	if body["error"].(map[string]any)["code"] != "invalid_state" {
		t.Errorf("unexpected error body: %v", body)
	}
}

func TestValidateDefinition(t *testing.T) {
	handler := newWorkflowRouter(nil, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflow-definition-validations", jsonBody(t, map[string]string{
		"definition_format":   "yaml",
		"definition_document": apiValidDocument,
	}), true)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := decodeObject(t, recorder)
	if body["valid"] != true || body["display_name"] != "pipeline" || body["workflow_version"] != "1" {
		t.Errorf("unexpected validation body: %v", body)
	}
	if body["node_count"] != float64(1) || body["edge_count"] != float64(2) {
		t.Errorf("unexpected counts: %v", body)
	}
	if issues, ok := body["issues"].([]any); !ok || len(issues) != 0 {
		t.Errorf("issues must be an empty array, got %v", body["issues"])
	}
}

func TestValidateDefinitionReportsIssues(t *testing.T) {
	handler := newWorkflowRouter(nil, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflow-definition-validations", jsonBody(t, map[string]string{
		"definition_format":   "yaml",
		"definition_document": "kind: Workflow\n",
	}), true)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := decodeObject(t, recorder)
	if body["valid"] != false {
		t.Errorf("valid = %v", body["valid"])
	}
	issues := body["issues"].([]any)
	if len(issues) == 0 {
		t.Fatal("issues must not be empty")
	}
	first := issues[0].(map[string]any)
	if first["code"] != "api_version_unsupported" {
		t.Errorf("unexpected issue: %v", first)
	}
	if body["node_count"] != float64(0) || body["edge_count"] != float64(0) {
		t.Errorf("unexpected counts: %v", body)
	}
}

func TestWorkflowEndpointsUnavailableWithoutStorage(t *testing.T) {
	handler := newWorkflowRouter(nil, headerTenant)

	paths := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/v1/workflows", jsonBody(t, map[string]string{
			"definition_format":   "yaml",
			"definition_document": apiValidDocument,
		})},
		{http.MethodGet, "/v1/workflows/wf-1", ""},
		{http.MethodPost, "/v1/workflows/wf-1/definition-versions", jsonBody(t, map[string]string{
			"workflow_id":         "wf-1",
			"definition_format":   "yaml",
			"definition_document": apiValidDocument,
		})},
	}
	for _, test := range paths {
		recorder := doRequest(t, handler, test.method, test.path, test.body, true)
		if recorder.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s status = %d", test.method, test.path, recorder.Code)
		}
	}
}
