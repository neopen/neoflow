// Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package api

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/domain/execution"
	"github.com/neopen/neoflow/internal/platform/httpx"
)

const (
	defaultRunListLimit = 20
	maxRunListLimit     = 100
)

// RunService 是 HTTP 层依赖的运行用例集合。
type RunService interface {
	StartRun(ctx context.Context, tenantID, workflowID string) (workflowapp.RunView, error)
	GetRun(ctx context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error)
	ListRuns(ctx context.Context, tenantID, workflowID string, limit int) ([]*execution.Run, error)
	CancelRun(ctx context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error)
	PauseRun(ctx context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error)
	ResumeRun(ctx context.Context, tenantID, workflowID, runID string) (workflowapp.RunView, error)
}

type runHandler struct {
	service       RunService
	resolveTenant func(*http.Request) (string, error)
	logger        *slog.Logger
}

type runSummary struct {
	RunID             string     `json:"run_id"`
	WorkflowID        string     `json:"workflow_id"`
	DefinitionVersion string     `json:"definition_version"`
	State             string     `json:"state"`
	Revision          uint64     `json:"revision"`
	CreatedAt         time.Time  `json:"created_at"`
	StartedAt         time.Time  `json:"started_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
	FinishedAt        *time.Time `json:"finished_at,omitempty"`
}

type runNode struct {
	NodeExecutionID   string     `json:"node_execution_id"`
	NodeID            string     `json:"node_id"`
	TaskType          string     `json:"task_type"`
	Agent             string     `json:"agent,omitempty"`
	State             string     `json:"state"`
	Attempt           int        `json:"attempt"`
	FencingToken      int64      `json:"fencing_token"`
	ProgressPercent   float64    `json:"progress_percent"`
	ProgressStage     string     `json:"progress_stage,omitempty"`
	ProgressMessage   string     `json:"progress_message,omitempty"`
	ProgressUpdatedAt *time.Time `json:"progress_updated_at,omitempty"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

type runView struct {
	Run   runSummary `json:"run"`
	Nodes []runNode  `json:"nodes"`
}

type runList struct {
	Runs []runSummary `json:"runs"`
}

func registerRunRoutes(mux *http.ServeMux, deps Deps) {
	if deps.Runs == nil {
		return
	}
	handler := runHandler{service: deps.Runs, resolveTenant: deps.ResolveTenant, logger: deps.Logger}
	mux.HandleFunc("POST /v1/workflows/{workflow_id}/runs", handler.start)
	mux.HandleFunc("GET /v1/workflows/{workflow_id}/runs", handler.list)
	mux.HandleFunc("GET /v1/workflows/{workflow_id}/runs/{run_id}", handler.get)
	mux.HandleFunc("POST /v1/workflows/{workflow_id}/runs/{run_id}/cancel", handler.cancel)
	mux.HandleFunc("POST /v1/workflows/{workflow_id}/runs/{run_id}/pause", handler.pause)
	mux.HandleFunc("POST /v1/workflows/{workflow_id}/runs/{run_id}/resume", handler.resume)
}

func (h runHandler) start(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, ok := h.requireScope(w, r)
	if !ok {
		return
	}
	view, err := h.service.StartRun(r.Context(), tenant, workflowID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	w.Header().Set("Location", "/v1/workflows/"+workflowID+"/runs/"+view.Run.ID)
	httpx.WriteJSON(w, http.StatusCreated, newRunView(view))
}

func (h runHandler) get(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, ok := h.requireScope(w, r)
	if !ok {
		return
	}
	runID := strings.TrimSpace(r.PathValue("run_id"))
	if runID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "run_id must not be empty")
		return
	}
	view, err := h.service.GetRun(r.Context(), tenant, workflowID, runID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newRunView(view))
}

func (h runHandler) list(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, ok := h.requireScope(w, r)
	if !ok {
		return
	}
	limit, ok := parseRunLimit(w, r)
	if !ok {
		return
	}
	runs, err := h.service.ListRuns(r.Context(), tenant, workflowID, limit)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	items := make([]runSummary, len(runs))
	for i, item := range runs {
		items[i] = newRunSummary(item)
	}
	httpx.WriteJSON(w, http.StatusOK, runList{Runs: items})
}

func (h runHandler) cancel(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, ok := h.requireScope(w, r)
	if !ok {
		return
	}
	runID := strings.TrimSpace(r.PathValue("run_id"))
	if runID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "run_id must not be empty")
		return
	}
	view, err := h.service.CancelRun(r.Context(), tenant, workflowID, runID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newRunView(view))
}

func (h runHandler) pause(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, runID, ok := h.controlScope(w, r)
	if !ok {
		return
	}
	view, err := h.service.PauseRun(r.Context(), tenant, workflowID, runID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newRunView(view))
}

func (h runHandler) resume(w http.ResponseWriter, r *http.Request) {
	tenant, workflowID, runID, ok := h.controlScope(w, r)
	if !ok {
		return
	}
	view, err := h.service.ResumeRun(r.Context(), tenant, workflowID, runID)
	if err != nil {
		writeWorkflowError(w, r, h.logger, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newRunView(view))
}

func (h runHandler) controlScope(w http.ResponseWriter, r *http.Request) (string, string, string, bool) {
	tenant, workflowID, ok := h.requireScope(w, r)
	if !ok {
		return "", "", "", false
	}
	runID := strings.TrimSpace(r.PathValue("run_id"))
	if runID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "run_id must not be empty")
		return "", "", "", false
	}
	return tenant, workflowID, runID, true
}

func (h runHandler) requireScope(w http.ResponseWriter, r *http.Request) (string, string, bool) {
	if h.service == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "storage_unavailable", storageUnavailableDetail)
		return "", "", false
	}
	workflowID := strings.TrimSpace(r.PathValue("workflow_id"))
	if workflowID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "workflow_id must not be empty")
		return "", "", false
	}
	if h.resolveTenant == nil {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", tenantIdentityRequiredDetail)
		return "", "", false
	}
	tenant, err := h.resolveTenant(r)
	if err != nil || strings.TrimSpace(tenant) == "" {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", tenantIdentityRequiredDetail)
		return "", "", false
	}
	return tenant, workflowID, true
}

func parseRunLimit(w http.ResponseWriter, r *http.Request) (int, bool) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return defaultRunListLimit, true
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit <= 0 || limit > maxRunListLimit {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request",
			"limit must be an integer between 1 and "+strconv.Itoa(maxRunListLimit))
		return 0, false
	}
	return limit, true
}

func newRunSummary(item *execution.Run) runSummary {
	summary := runSummary{
		RunID:             item.ID,
		WorkflowID:        item.WorkflowID,
		DefinitionVersion: item.DefinitionVersion,
		State:             string(item.State),
		Revision:          item.Revision,
		CreatedAt:         item.CreatedAt.UTC(),
		StartedAt:         item.StartedAt.UTC(),
		UpdatedAt:         item.UpdatedAt.UTC(),
	}
	if item.FinishedAt != nil {
		finished := item.FinishedAt.UTC()
		summary.FinishedAt = &finished
	}
	return summary
}

func newRunView(view workflowapp.RunView) runView {
	nodes := make([]runNode, len(view.Nodes))
	for i, item := range view.Nodes {
		var progressUpdatedAt *time.Time
		if !item.ProgressUpdatedAt.IsZero() {
			value := item.ProgressUpdatedAt.UTC()
			progressUpdatedAt = &value
		}
		nodes[i] = runNode{
			NodeExecutionID:   item.ID,
			NodeID:            item.NodeID,
			TaskType:          item.TaskType,
			Agent:             item.Agent,
			State:             string(item.State),
			Attempt:           item.Attempt,
			FencingToken:      item.FencingToken,
			ProgressPercent:   item.ProgressPercent,
			ProgressStage:     item.ProgressStage,
			ProgressMessage:   item.ProgressMessage,
			ProgressUpdatedAt: progressUpdatedAt,
			UpdatedAt:         item.UpdatedAt.UTC(),
		}
	}
	return runView{Run: newRunSummary(view.Run), Nodes: nodes}
}
