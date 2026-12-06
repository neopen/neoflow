// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/health"
	"github.com/neopen/neoflow/internal/version"
)

type stubRunService struct {
	startView       workflowapp.RunView
	startErr        error
	getView         workflowapp.RunView
	getErr          error
	listRuns        []*execution.Run
	listErr         error
	cancelView      workflowapp.RunView
	cancelErr       error
	pauseView       workflowapp.RunView
	pauseErr        error
	resumeView      workflowapp.RunView
	resumeErr       error
	lastTenant      string
	lastWorkflowID  string
	lastRunID       string
	lastListLimit   int
	cancelCallCount int
	pauseCallCount  int
	resumeCallCount int
}

func (s *stubRunService) StartRun(_ context.Context, tenantID, workflowID string) (workflowapp.RunView, error) {
	s.lastTenant = tenantID
	s.lastWorkflowID = workflowID
	return s.startView, s.startErr
}

func (s *stubRunService) GetRun(_ context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error) {
	s.lastTenant = tenantID
	s.lastWorkflowID = workflowID
	s.lastRunID = runID
	return s.getView, s.getErr
}

func (s *stubRunService) ListRuns(_ context.Context, tenantID, workflowID string, limit int) ([]*execution.Run, error) {
	s.lastTenant = tenantID
	s.lastWorkflowID = workflowID
	s.lastListLimit = limit
	return s.listRuns, s.listErr
}

func (s *stubRunService) CancelRun(_ context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error) {
	s.lastTenant = tenantID
	s.lastWorkflowID = workflowID
	s.lastRunID = runID
	s.cancelCallCount++
	return s.cancelView, s.cancelErr
}

func (s *stubRunService) PauseRun(_ context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error) {
	s.lastTenant = tenantID
	s.lastWorkflowID = workflowID
	s.lastRunID = runID
	s.pauseCallCount++
	return s.pauseView, s.pauseErr
}

func (s *stubRunService) ResumeRun(_ context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error) {
	s.lastTenant = tenantID
	s.lastWorkflowID = workflowID
	s.lastRunID = runID
	s.resumeCallCount++
	return s.resumeView, s.resumeErr
}

func sampleRunView(state execution.RunState, nodeState execution.NodeState) workflowapp.RunView {
	return workflowapp.RunView{
		Run: &execution.Run{
			ID:                "run-1",
			TenantID:          apiTenant,
			WorkflowID:        "wf-1",
			DefinitionVersion: "2",
			State:             state,
			Revision:          1,
			CreatedAt:         apiNow,
			StartedAt:         apiNow,
			UpdatedAt:         apiNow,
		},
		Nodes: []*execution.NodeExecution{{
			ID:        "node-exec-1",
			RunID:     "run-1",
			NodeID:    "a",
			TaskType:  "noop",
			State:     nodeState,
			Revision:  1,
			CreatedAt: apiNow,
			UpdatedAt: apiNow,
		}},
	}
}

func newRunRouter(service RunService, resolver func(*http.Request) (string, error)) http.Handler {
	return NewRouter(Deps{
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Health:        health.New(time.Second),
		Version:       version.Info{Version: "test"},
		ContractCount: 97,
		Runs:          service,
		ResolveTenant: resolver,
	})
}

func TestStartRunEndpoint(t *testing.T) {
	service := &stubRunService{startView: sampleRunView(execution.RunRunning, execution.NodeReady)}
	handler := newRunRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/runs", "", true)
	if recorder.Code != http.StatusCreated {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if location := recorder.Header().Get("Location"); location != "/v1/workflows/wf-1/runs/run-1" {
		t.Errorf("Location = %q", location)
	}
	body := decodeObject(t, recorder)
	run := body["run"].(map[string]any)
	if run["run_id"] != "run-1" || run["state"] != "RUNNING" {
		t.Errorf("unexpected run payload: %+v", run)
	}
	if service.lastTenant != apiTenant || service.lastWorkflowID != "wf-1" {
		t.Errorf("scope = %s/%s", service.lastTenant, service.lastWorkflowID)
	}
}

func TestRunEndpointsRequireTenant(t *testing.T) {
	service := &stubRunService{startView: sampleRunView(execution.RunRunning, execution.NodeReady)}
	handler := newRunRouter(service, headerTenant)

	for _, request := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/workflows/wf-1/runs"},
		{http.MethodGet, "/v1/workflows/wf-1/runs/run-1"},
		{http.MethodPost, "/v1/workflows/wf-1/runs/run-1/cancel"},
		{http.MethodPost, "/v1/workflows/wf-1/runs/run-1/pause"},
		{http.MethodPost, "/v1/workflows/wf-1/runs/run-1/resume"},
		{http.MethodGet, "/v1/workflows/wf-1/runs"},
	} {
		recorder := doRequest(t, handler, request.method, request.path, "", false)
		if recorder.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want 401", request.method, request.path, recorder.Code)
		}
	}
}

func TestGetAndCancelRunEndpoints(t *testing.T) {
	service := &stubRunService{
		getView:    sampleRunView(execution.RunRunning, execution.NodeReady),
		cancelView: sampleRunView(execution.RunCancelled, execution.NodeCancelled),
	}
	handler := newRunRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodGet, "/v1/workflows/wf-1/runs/run-1", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("get status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.lastRunID != "run-1" {
		t.Errorf("get run id = %q", service.lastRunID)
	}

	recorder = doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/runs/run-1/cancel", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("cancel status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := decodeObject(t, recorder)
	run := body["run"].(map[string]any)
	if run["state"] != "CANCELLED" {
		t.Errorf("unexpected cancelled payload: %+v", run)
	}
	if service.cancelCallCount != 1 {
		t.Errorf("cancel calls = %d, want 1", service.cancelCallCount)
	}
}

func TestPauseAndResumeRunEndpoints(t *testing.T) {
	service := &stubRunService{
		pauseView:  sampleRunView(execution.RunPausing, execution.NodeRunning),
		resumeView: sampleRunView(execution.RunRunning, execution.NodeRunning),
	}
	handler := newRunRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/runs/run-1/pause", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("pause status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.pauseCallCount != 1 {
		t.Errorf("pause calls = %d, want 1", service.pauseCallCount)
	}
	recorder = doRequest(t, handler, http.MethodPost, "/v1/workflows/wf-1/runs/run-1/resume", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("resume status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.resumeCallCount != 1 {
		t.Errorf("resume calls = %d, want 1", service.resumeCallCount)
	}
}

func TestListRunsEndpoint(t *testing.T) {
	run := sampleRunView(execution.RunRunning, execution.NodeReady).Run
	service := &stubRunService{listRuns: []*execution.Run{run}}
	handler := newRunRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodGet, "/v1/workflows/wf-1/runs?limit=10", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.lastListLimit != 10 {
		t.Errorf("limit = %d, want 10", service.lastListLimit)
	}
	body := decodeObject(t, recorder)
	runs := body["runs"].([]any)
	if len(runs) != 1 {
		t.Fatalf("runs = %d, want 1", len(runs))
	}

	for _, value := range []string{"0", "101", "abc"} {
		recorder = doRequest(t, handler, http.MethodGet, "/v1/workflows/wf-1/runs?limit="+value, "", true)
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("limit=%s status = %d, want 400", value, recorder.Code)
		}
	}
}

func TestRunNotFoundMapsTo404(t *testing.T) {
	service := &stubRunService{getErr: ports.ErrNotFound}
	handler := newRunRouter(service, headerTenant)

	recorder := doRequest(t, handler, http.MethodGet, "/v1/workflows/wf-1/runs/missing", "", true)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
}
