// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/definition"
	"github.com/neopen/neoflow/internal/domain/dag"
	"github.com/neopen/neoflow/internal/domain/sandbox"
	"github.com/neopen/neoflow/internal/domain/statemachine"
	"github.com/neopen/neoflow/internal/domain/workflow"
	"github.com/neopen/neoflow/internal/platform/httpx"
)

const (
	// TenantHeader 携带网关注入的租户身份；NeoFlow 必须部署在完成认证的网关之后。
	TenantHeader = "X-NeoFlow-Tenant-ID"

	maxRequestBodyBytes          = 8 << 20
	maxDefinitionDocumentRunes   = 1 << 20
	maxTenantIdentityRunes       = 128
	tenantIdentityRequiredDetail = "tenant identity is required"
	storageUnavailableDetail     = "workflow storage is not configured"
)

// WorkflowService 是 HTTP 层依赖的工作流用例集合。
type WorkflowService interface {
	Create(ctx context.Context, input workflowapp.CreateInput) (*workflow.Workflow, error)
	GetDefinitionView(ctx context.Context, tenantID, workflowID string) (workflowapp.DefinitionView, error)
	PublishDefinition(ctx context.Context, tenantID, workflowID string, document []byte) (*workflow.Workflow, error)
}

// HeaderTenantResolver 信任网关注入的租户头。网关必须先完成认证并剥离客户端自带的同名头，
// NeoFlow 不得直接暴露给不可信客户端。
func HeaderTenantResolver(header string) func(*http.Request) (string, error) {
	return func(r *http.Request) (string, error) {
		tenant := strings.TrimSpace(r.Header.Get(header))
		if tenant == "" {
			return "", errors.New("tenant identity is missing")
		}
		if utf8.RuneCountInString(tenant) > maxTenantIdentityRunes {
			return "", errors.New("tenant identity is too long")
		}
		return tenant, nil
	}
}

type workflowHandler struct {
	service       WorkflowService
	resolveTenant func(*http.Request) (string, error)
	logger        *slog.Logger
}

func registerWorkflowRoutes(mux *http.ServeMux, deps Deps) {
	handler := workflowHandler{
		service:       deps.Workflows,
		resolveTenant: deps.ResolveTenant,
		logger:        deps.Logger,
	}
	mux.HandleFunc("POST /v1/workflows", handler.create)
	mux.HandleFunc("GET /v1/workflows/{workflow_id}", handler.get)
	mux.HandleFunc("POST /v1/workflows/{workflow_id}/definition-versions", handler.publish)
	mux.HandleFunc("POST /v1/workflow-definition-validations", handler.validate)
}

type definitionRequest struct {
	DefinitionFormat   string `json:"definition_format"`
	DefinitionDocument string `json:"definition_document"`
}

type publishDefinitionRequest struct {
	WorkflowID         string `json:"workflow_id"`
	DefinitionFormat   string `json:"definition_format"`
	DefinitionDocument string `json:"definition_document"`
}

type workflowSummary struct {
	WorkflowID      string    `json:"workflow_id"`
	DisplayName     string    `json:"display_name"`
	WorkflowVersion string    `json:"workflow_version"`
	State           string    `json:"state"`
	Revision        uint64    `json:"revision"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type definitionNode struct {
	NodeID         string             `json:"node_id"`
	TaskType       string             `json:"task_type"`
	Agent          string             `json:"agent,omitempty"`
	ExecutionTrust sandbox.TrustLevel `json:"execution_trust,omitempty"`
	SandboxPolicy  *sandbox.Policy    `json:"sandbox_policy,omitempty"`
	Priority       int                `json:"priority"`
	TimeoutMS      int64              `json:"timeout_ms,omitempty"`
	MaxAttempts    int                `json:"max_attempts"`
	RetryBackoffMS int64              `json:"retry_backoff_ms,omitempty"`
	JoinPolicy     string             `json:"join_policy"`
}

type definitionEdge struct {
	FromNodeID string `json:"from_node_id"`
	ToNodeID   string `json:"to_node_id"`
}

type definitionProjection struct {
	WorkflowID      string           `json:"workflow_id"`
	DisplayName     string           `json:"display_name"`
	WorkflowVersion string           `json:"workflow_version"`
	Nodes           []definitionNode `json:"nodes"`
	Edges           []definitionEdge `json:"edges"`
	CreatedAt       time.Time        `json:"created_at"`
}

type workflowDefinitionView struct {
	Workflow   workflowSummary      `json:"workflow"`
	Definition definitionProjection `json:"definition"`
}

type validationIssue struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type validationResponse struct {
	Valid           bool              `json:"valid"`
	DisplayName     string            `json:"display_name,omitempty"`
	WorkflowVersion string            `json:"workflow_version,omitempty"`
	NodeCount       int               `json:"node_count"`
	EdgeCount       int               `json:"edge_count"`
	Issues          []validationIssue `json:"issues"`
}

func (h workflowHandler) create(w http.ResponseWriter, r *http.Request) {
	if !h.requireService(w) {
		return
	}
	tenant, ok := h.requireTenant(w, r)
	if !ok {
		return
	}
	var request definitionRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	document, ok := definitionDocument(w, request.DefinitionFormat, request.DefinitionDocument)
	if !ok {
		return
	}

	item, err := h.service.Create(r.Context(), workflowapp.CreateInput{TenantID: tenant, Document: document})
	if err != nil {
		h.writeServiceError(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/workflows/"+item.ID)
	httpx.WriteJSON(w, http.StatusCreated, newWorkflowSummary(item))
}

func (h workflowHandler) get(w http.ResponseWriter, r *http.Request) {
	if !h.requireService(w) {
		return
	}
	tenant, ok := h.requireTenant(w, r)
	if !ok {
		return
	}
	workflowID := strings.TrimSpace(r.PathValue("workflow_id"))
	if workflowID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "workflow_id must not be empty")
		return
	}

	view, err := h.service.GetDefinitionView(r.Context(), tenant, workflowID)
	if err != nil {
		h.writeServiceError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newDefinitionView(view.Workflow, view.Definition))
}

func (h workflowHandler) publish(w http.ResponseWriter, r *http.Request) {
	if !h.requireService(w) {
		return
	}
	tenant, ok := h.requireTenant(w, r)
	if !ok {
		return
	}
	workflowID := strings.TrimSpace(r.PathValue("workflow_id"))
	if workflowID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "workflow_id must not be empty")
		return
	}
	var request publishDefinitionRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	if request.WorkflowID != workflowID {
		httpx.WriteError(w, http.StatusBadRequest, "workflow_id_mismatch", "body workflow_id must match the path")
		return
	}
	document, ok := definitionDocument(w, request.DefinitionFormat, request.DefinitionDocument)
	if !ok {
		return
	}

	item, err := h.service.PublishDefinition(r.Context(), tenant, workflowID, document)
	if err != nil {
		h.writeServiceError(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newWorkflowSummary(item))
}

func (h workflowHandler) validate(w http.ResponseWriter, r *http.Request) {
	var request definitionRequest
	if !decodeRequest(w, r, &request) {
		return
	}
	document, ok := definitionDocument(w, request.DefinitionFormat, request.DefinitionDocument)
	if !ok {
		return
	}
	httpx.WriteJSON(w, http.StatusOK, newValidationResponse(definition.Validate(document)))
}

func (h workflowHandler) requireService(w http.ResponseWriter) bool {
	if h.service == nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "storage_unavailable", storageUnavailableDetail)
		return false
	}
	return true
}

func (h workflowHandler) requireTenant(w http.ResponseWriter, r *http.Request) (string, bool) {
	if h.resolveTenant == nil {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", tenantIdentityRequiredDetail)
		return "", false
	}
	tenant, err := h.resolveTenant(r)
	if err != nil || strings.TrimSpace(tenant) == "" {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", tenantIdentityRequiredDetail)
		return "", false
	}
	return tenant, true
}

func (h workflowHandler) writeServiceError(w http.ResponseWriter, r *http.Request, err error) {
	writeWorkflowError(w, r, h.logger, err)
}

func writeWorkflowError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	switch {
	case errors.Is(err, ports.ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, "not_found", "resource not found")
		return
	case errors.Is(err, ports.ErrAlreadyExists), errors.Is(err, ports.ErrRevisionConflict):
		httpx.WriteError(w, http.StatusConflict, "conflict", "resource conflict")
		return
	case errors.Is(err, workflowapp.ErrDefinitionVersionNotAdvanced):
		httpx.WriteError(w, http.StatusConflict, "version_conflict", err.Error())
		return
	case errors.Is(err, workflowapp.ErrDefinitionNameMismatch):
		httpx.WriteError(w, http.StatusUnprocessableEntity, "definition_name_mismatch", err.Error())
		return
	case errors.Is(err, recoveryapp.ErrRecoveryInvalidInput):
		httpx.WriteError(w, http.StatusUnprocessableEntity, "invalid_request", err.Error())
		return
	case errors.Is(err, recoveryapp.ErrRecoveryNotManual):
		httpx.WriteError(w, http.StatusConflict, "recovery_not_manual", err.Error())
		return
	case errors.Is(err, recoveryapp.ErrRecoveryClosed):
		httpx.WriteError(w, http.StatusConflict, "recovery_conflict", err.Error())
		return
	case errors.Is(err, recoveryapp.ErrRecoveryNotActionable):
		httpx.WriteError(w, http.StatusConflict, "recovery_not_actionable", err.Error())
		return
	case errors.Is(err, recoveryapp.ErrRecoveryCheckpointIncompatible):
		httpx.WriteError(w, http.StatusConflict, "recovery_checkpoint_incompatible", err.Error())
		return
	case errors.Is(err, recoveryapp.ErrRecoveryNoCandidate):
		httpx.WriteError(w, http.StatusConflict, "recovery_no_candidate", err.Error())
		return
	}

	var definitionErr *definition.Error
	if errors.As(err, &definitionErr) {
		httpx.WriteError(w, http.StatusUnprocessableEntity, definitionErr.Code, definitionErr.Message)
		return
	}
	var dagErr *dag.ValidationError
	if errors.As(err, &dagErr) && len(dagErr.Issues) > 0 {
		httpx.WriteError(w, http.StatusUnprocessableEntity, dagErr.Issues[0].Code, dagErr.Issues[0].Message)
		return
	}
	var transitionErr *statemachine.InvalidTransitionError
	if errors.As(err, &transitionErr) {
		httpx.WriteError(w, http.StatusConflict, "invalid_state", transitionErr.Error())
		return
	}

	logger.Error("workflow request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	httpx.WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
}

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(dst); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpx.WriteError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds limit")
			return false
		}
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "invalid request body: "+err.Error())
		return false
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "request body must contain a single JSON object")
		return false
	}
	return true
}

func definitionDocument(w http.ResponseWriter, format, document string) ([]byte, bool) {
	if format != "yaml" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", `definition_format must be "yaml"`)
		return nil, false
	}
	if document == "" {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", "definition_document must not be empty")
		return nil, false
	}
	if utf8.RuneCountInString(document) > maxDefinitionDocumentRunes {
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "definition_document exceeds 1 MiB")
		return nil, false
	}
	return []byte(document), true
}

func newWorkflowSummary(item *workflow.Workflow) workflowSummary {
	return workflowSummary{
		WorkflowID:      item.ID,
		DisplayName:     item.Name,
		WorkflowVersion: item.DefinitionVersion,
		State:           string(item.Status),
		Revision:        item.Revision,
		CreatedAt:       item.CreatedAt.UTC(),
		UpdatedAt:       item.UpdatedAt.UTC(),
	}
}

func newDefinitionView(item *workflow.Workflow, snapshot ports.Definition) workflowDefinitionView {
	nodes := make([]definitionNode, len(snapshot.Nodes))
	for i, node := range snapshot.Nodes {
		join := node.Join
		if join == "" {
			join = dag.JoinAll
		}
		maxAttempts := node.MaxAttempts
		if maxAttempts == 0 {
			maxAttempts = dag.DefaultMaxAttempts
		}
		nodes[i] = definitionNode{
			NodeID:         node.ID,
			TaskType:       node.TaskType,
			Agent:          node.Agent,
			ExecutionTrust: node.ExecutionTrust,
			SandboxPolicy:  node.SandboxPolicy,
			Priority:       node.Priority,
			TimeoutMS:      int64(node.Timeout / time.Millisecond),
			MaxAttempts:    maxAttempts,
			RetryBackoffMS: int64(node.RetryBackoff / time.Millisecond),
			JoinPolicy:     string(join),
		}
	}
	edges := make([]definitionEdge, len(snapshot.Edges))
	for i, edge := range snapshot.Edges {
		edges[i] = definitionEdge{FromNodeID: edge.From, ToNodeID: edge.To}
	}
	return workflowDefinitionView{
		Workflow: newWorkflowSummary(item),
		Definition: definitionProjection{
			WorkflowID:      item.ID,
			DisplayName:     item.Name,
			WorkflowVersion: item.DefinitionVersion,
			Nodes:           nodes,
			Edges:           edges,
			CreatedAt:       snapshot.CreatedAt.UTC(),
		},
	}
}

func newValidationResponse(report definition.Report) validationResponse {
	issues := make([]validationIssue, 0, len(report.Issues))
	for _, issue := range report.Issues {
		issues = append(issues, validationIssue{Code: issue.Code, Message: issue.Message})
	}
	response := validationResponse{
		Valid:     report.Valid,
		NodeCount: report.Nodes,
		EdgeCount: report.Edges,
		Issues:    issues,
	}
	if report.Valid {
		response.DisplayName = report.Name
		response.WorkflowVersion = strconv.FormatUint(report.Version, 10)
	}
	return response
}
