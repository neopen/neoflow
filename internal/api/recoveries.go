// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package api

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	"github.com/neopen/neoflow/internal/domain/recovery"
	"github.com/neopen/neoflow/internal/platform/httpx"
)

// RecoveryService 是 HTTP 层依赖的人工恢复闭环用例集合。
type RecoveryService interface {
	ListRecoveries(ctx context.Context, tenantID, workflowID, runID string) ([]*recovery.Record, error)
	GetRecovery(ctx context.Context, tenantID, workflowID, runID, recoveryID string) (*recovery.Record, error)
	ResolveManual(ctx context.Context, input recoveryapp.ResolveManualInput) (recoveryapp.ResolveManualResult, error)
}

type recoveryHandler struct {
	service       RecoveryService
	resolveTenant func(*http.Request) (string, error)
	logger        *slog.Logger
}

type recoveryRecordView struct {
	RecoveryID               string     `json:"recovery_id"`
	RequestID                string     `json:"request_id"`
	DecisionID               string     `json:"decision_id"`
	Decision                 string     `json:"decision"`
	Status                   string     `json:"recovery_status"`
	Reason                   string     `json:"reason"`
	Message                  string     `json:"message,omitempty"`
	ExecutionID              string     `json:"execution_id"`
	NodeExecutionID          string     `json:"node_execution_id"`
	PreviousAssignmentID     string     `json:"previous_assignment_id"`
	NewAssignmentID          string     `json:"new_assignment_id,omitempty"`
	PreviousWorkerInstanceID string     `json:"previous_worker_instance_id,omitempty"`
	CheckpointID             string     `json:"checkpoint_id,omitempty"`
	ReplaySafety             string     `json:"replay_safety"`
	PreviousFencingToken     int64      `json:"previous_fencing_token"`
	NewFencingToken          int64      `json:"new_fencing_token,omitempty"`
	CreatedAt                time.Time  `json:"created_at"`
	DecidedAt                *time.Time `json:"decided_at,omitempty"`
	CompletedAt              *time.Time `json:"completed_at,omitempty"`
	Revision                 uint64     `json:"revision"`
}

type recoveryList struct {
	Recoveries []recoveryRecordView `json:"recoveries"`
}

type resolveRecoveryRequest struct {
	Action  string `json:"action"`
	Message string `json:"message"`
}

type resolveRecoveryResponse struct {
	Applied  bool               `json:"applied"`
	Recovery recoveryRecordView `json:"recovery"`
}

func registerRecoveryRoutes(mux *http.ServeMux, deps Deps) {
	if deps.Recoveries == nil {
		return
	}
	handler := recoveryHandler{service: deps.Recoveries, resolveTenant: deps.ResolveTenant, logger: deps.Logger}
	mux.HandleFunc("GET /v1/workflows/{workflow_id}/runs/{run_id}/recoveries", handler.list)
	mux.HandleFunc("GET /v1/workflows/{workflow_id}/runs/{run_id}/recoveries/{recovery_id}", handler.get)
	mux.HandleFunc("POST /v1/workflows/{workflow_id}/runs/{run_id}/recoveries/{recovery_id}/resolve", handler.resolve)
}

func (h recoveryHandler) list(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, runID, ok := h.requireScope(w, r)
	if !ok {
		return
	}
	items, err := h.service.ListRecoveries(r.Context(), tenant, workflowID, runID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	views := make([]recoveryRecordView, len(items))
	for i, item := range items {
		views[i] = newRecoveryRecordView(item)
	}
	httpx.WriteJSON(w, http.StatusOK, recoveryList{Recoveries: views})
}

func (h recoveryHandler) get(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, runID, recoveryID, ok := h.requireRecoveryScope(w, r)
	if !ok {
		return
	}
	item, err := h.service.GetRecovery(r.Context(), tenant, workflowID, runID, recoveryID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newRecoveryRecordView(item))
}

func (h recoveryHandler) resolve(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, runID, recoveryID, ok := h.requireRecoveryScope(w, r)
	if !ok {
		return
	}
	var request resolveRecoveryRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	action := recoveryapp.ManualRecoveryAction(strings.ToUpper(strings.TrimSpace(request.Action)))
	if action != recoveryapp.ManualActionRequeue && action != recoveryapp.ManualActionAbort {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request",
			`action must be "REQUEUE" or "ABORT"`)
		return
	}
	result, err := h.service.ResolveManual(r.Context(), recoveryapp.ResolveManualInput{
		TenantID:   tenant,
		WorkflowID: workflowID,
		RunID:      runID,
		RecoveryID: recoveryID,
		Action:     action,
		Message:    request.Message,
	})
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, resolveRecoveryResponse{
		Applied:  result.Applied,
		Recovery: newRecoveryRecordView(result.Recovery),
	})
}

func (h recoveryHandler) requireScope(w http.ResponseWriter, r *http.Request) (string, string, string, bool) {
	if h.service == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "storage_unavailable", storageUnavailableDetail)
		return "", "", "", false
	}
	workflowID := strings.TrimSpace(r.PathValue("workflow_id"))
	if workflowID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "workflow_id must not be empty")
		return "", "", "", false
	}
	runID := strings.TrimSpace(r.PathValue("run_id"))
	if runID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "run_id must not be empty")
		return "", "", "", false
	}
	if h.resolveTenant == nil {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", tenantIdentityRequiredDetail)
		return "", "", "", false
	}
	tenant, err := h.resolveTenant(r)
	if err != nil || strings.TrimSpace(tenant) == "" {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", tenantIdentityRequiredDetail)
		return "", "", "", false
	}
	return tenant, workflowID, runID, true
}

func (h recoveryHandler) requireRecoveryScope(w http.ResponseWriter, r *http.Request) (string, string, string, string, bool) {
	tenant, workflowID, runID, ok := h.requireScope(w, r)
	if !ok {
		return "", "", "", "", false
	}
	recoveryID := strings.TrimSpace(r.PathValue("recovery_id"))
	if recoveryID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "recovery_id must not be empty")
		return "", "", "", "", false
	}
	return tenant, workflowID, runID, recoveryID, true
}

func newRecoveryRecordView(item *recovery.Record) recoveryRecordView {
	view := recoveryRecordView{
		RecoveryID:               item.ID,
		RequestID:                item.RequestID,
		DecisionID:               item.DecisionID,
		Decision:                 string(item.Decision),
		Status:                   string(item.Status),
		Reason:                   item.Reason,
		Message:                  item.Message,
		ExecutionID:              item.ExecutionID,
		NodeExecutionID:          item.NodeExecutionID,
		PreviousAssignmentID:     item.AssignmentID,
		NewAssignmentID:          item.NewAssignmentID,
		PreviousWorkerInstanceID: item.WorkerInstanceID,
		CheckpointID:             item.CheckpointID,
		ReplaySafety:             string(item.ReplaySafety),
		PreviousFencingToken:     item.PreviousFencingToken,
		NewFencingToken:          item.NewFencingToken,
		CreatedAt:                item.CreatedAt.UTC(),
		Revision:                 item.Revision,
	}
	if item.DecidedAt != nil {
		decided := item.DecidedAt.UTC()
		view.DecidedAt = &decided
	}
	if item.CompletedAt != nil {
		completed := item.CompletedAt.UTC()
		view.CompletedAt = &completed
	}
	return view
}
