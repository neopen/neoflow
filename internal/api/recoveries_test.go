// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package api

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/domain/registry"
	"github.com/neopen/neoflow/internal/health"
	"github.com/neopen/neoflow/internal/version"
)

type stubRecoveryService struct {
	items        []*recovery.Record
	listErr      error
	item         *recovery.Record
	getErr       error
	resolve      recoveryapp.ResolveManualResult
	resolveErr   error
	lastTenant   string
	lastWorkflow string
	lastRun      string
	lastRecovery string
	lastAction   recoveryapp.ManualRecoveryAction
	lastMessage  string
	resolveCalls int
}

func (s *stubRecoveryService) ListRecoveries(_ context.Context, tenantID, workflowID, runID string) ([]*recovery.Record, error) {
	s.lastTenant = tenantID
	s.lastWorkflow = workflowID
	s.lastRun = runID
	return s.items, s.listErr
}

func (s *stubRecoveryService) GetRecovery(_ context.Context, tenantID, workflowID, runID, recoveryID string) (*recovery.Record, error) {
	s.lastTenant = tenantID
	s.lastWorkflow = workflowID
	s.lastRun = runID
	s.lastRecovery = recoveryID
	return s.item, s.getErr
}

func (s *stubRecoveryService) ResolveManual(_ context.Context, input recoveryapp.ResolveManualInput) (recoveryapp.ResolveManualResult, error) {
	s.lastTenant = input.TenantID
	s.lastWorkflow = input.WorkflowID
	s.lastRun = input.RunID
	s.lastRecovery = input.RecoveryID
	s.lastAction = input.Action
	s.lastMessage = input.Message
	s.resolveCalls++
	return s.resolve, s.resolveErr
}

func sampleRecoveryRecord(status recovery.RecordStatus, decision recovery.Decision) *recovery.Record {
	decidedAt := apiNow
	var completedAt *time.Time
	newAssignmentID := ""
	var newFencingToken int64
	if status == recovery.RecordCompleted {
		finished := apiNow.Add(time.Minute)
		completedAt = &finished
		newAssignmentID = "assignment-2"
		newFencingToken = 8
	}
	return &recovery.Record{
		ID:                   "recovery-1",
		RequestID:            "request-1",
		DecisionID:           "decision-1",
		TenantID:             apiTenant,
		WorkflowID:           "wf-1",
		RunID:                "run-1",
		ExecutionID:          "exec-1",
		NodeExecutionID:      "node-exec-1",
		AssignmentID:         "assignment-1",
		WorkerInstanceID:     "worker-instance-1",
		Reason:               "MANUAL",
		Message:              "operator inspected execution",
		Decision:             decision,
		Status:               status,
		ReplaySafety:         registry.ReplaySafe,
		PreviousFencingToken: 7,
		NewAssignmentID:      newAssignmentID,
		NewFencingToken:      newFencingToken,
		CreatedAt:            apiNow,
		DecidedAt:            &decidedAt,
		CompletedAt:          completedAt,
		Revision:             1,
	}
}

func newRecoveryRouter(service RecoveryService) http.Handler {
	return NewRouter(Deps{
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Health:        health.New(time.Second),
		Version:       version.Info{Version: "test"},
		ContractCount: 95,
		Recoveries:    service,
		ResolveTenant: headerTenant,
	})
}

func TestListAndGetRecoveryEndpoints(t *testing.T) {
	item := sampleRecoveryRecord(recovery.RecordInProgress, recovery.DecisionManual)
	service := &stubRecoveryService{items: []*recovery.Record{item}, item: item}
	router := newRecoveryRouter(service)

	recorder := doRequest(t, router, http.MethodGet, "/v1/workflows/wf-1/runs/run-1/recoveries", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("list status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	body := decodeObject(t, recorder)
	records := body["recoveries"].([]any)
	if len(records) != 1 {
		t.Fatalf("recoveries = %d, want 1", len(records))
	}
	record := records[0].(map[string]any)
	if record["recovery_id"] != "recovery-1" || record["recovery_status"] != "IN_PROGRESS" ||
		record["decision"] != "MANUAL" || record["previous_fencing_token"].(float64) != 7 {
		t.Fatalf("recovery payload = %+v", record)
	}
	if service.lastTenant != apiTenant || service.lastWorkflow != "wf-1" || service.lastRun != "run-1" {
		t.Fatalf("scope = %s/%s/%s", service.lastTenant, service.lastWorkflow, service.lastRun)
	}

	recorder = doRequest(t, router, http.MethodGet,
		"/v1/workflows/wf-1/runs/run-1/recoveries/recovery-1", "", true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("get status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.lastRecovery != "recovery-1" {
		t.Fatalf("recovery id = %q", service.lastRecovery)
	}
}

func TestResolveRecoveryEndpoint(t *testing.T) {
	resolved := sampleRecoveryRecord(recovery.RecordCompleted, recovery.DecisionManual)
	resolved.Revision = 2
	service := &stubRecoveryService{resolve: recoveryapp.ResolveManualResult{Recovery: resolved, Applied: true}}
	router := newRecoveryRouter(service)

	recorder := doRequest(t, router, http.MethodPost,
		"/v1/workflows/wf-1/runs/run-1/recoveries/recovery-1/resolve",
		`{"action":"REQUEUE","message":"operator confirmed safe replay"}`, true)
	if recorder.Code != http.StatusOK {
		t.Fatalf("resolve status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.resolveCalls != 1 || service.lastAction != recoveryapp.ManualActionRequeue ||
		service.lastMessage != "operator confirmed safe replay" || service.lastRecovery != "recovery-1" {
		t.Fatalf("service input = %+v", service)
	}
	body := decodeObject(t, recorder)
	if body["applied"] != true {
		t.Fatalf("applied = %v", body["applied"])
	}
	record := body["recovery"].(map[string]any)
	if record["recovery_status"] != "COMPLETED" || record["new_assignment_id"] != "assignment-2" ||
		record["new_fencing_token"].(float64) != 8 || record["completed_at"] == nil {
		t.Fatalf("resolved recovery = %+v", record)
	}

	recorder = doRequest(t, router, http.MethodPost,
		"/v1/workflows/wf-1/runs/run-1/recoveries/recovery-1/resolve",
		`{"action":"DROP"}`, true)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("invalid action status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	if service.resolveCalls != 1 {
		t.Fatalf("resolve calls = %d, want 1", service.resolveCalls)
	}
}

func TestRecoveryEndpointsRequireTenantAndMapErrors(t *testing.T) {
	service := &stubRecoveryService{}
	router := newRecoveryRouter(service)
	for _, request := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/v1/workflows/wf-1/runs/run-1/recoveries", ""},
		{http.MethodGet, "/v1/workflows/wf-1/runs/run-1/recoveries/recovery-1", ""},
		{http.MethodPost, "/v1/workflows/wf-1/runs/run-1/recoveries/recovery-1/resolve", `{"action":"ABORT"}`},
	} {
		recorder := doRequest(t, router, request.method, request.path, request.body, false)
		if recorder.Code != http.StatusUnauthorized {
			t.Errorf("%s %s status = %d, want 401", request.method, request.path, recorder.Code)
		}
	}

	service.resolveErr = fmt.Errorf("resolve: %w", recoveryapp.ErrRecoveryNoCandidate)
	recorder := doRequest(t, router, http.MethodPost,
		"/v1/workflows/wf-1/runs/run-1/recoveries/recovery-1/resolve", `{"action":"REQUEUE"}`, true)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
	errorBody := decodeObject(t, recorder)["error"].(map[string]any)
	if errorBody["code"] != "recovery_no_candidate" {
		t.Fatalf("error code = %v", errorBody["code"])
	}

	service.resolveErr = ports.ErrNotFound
	recorder = doRequest(t, router, http.MethodPost,
		"/v1/workflows/wf-1/runs/run-1/recoveries/missing/resolve", `{"action":"ABORT"}`, true)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("not found status = %d, body = %s", recorder.Code, recorder.Body.String())
	}
}
