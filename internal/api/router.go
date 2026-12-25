// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package api 提供 HTTP 路由、运维探针与统一错误响应。
package api

import (
	"log/slog"
	"net/http"

	"github.com/neopen/neoflow/internal/health"
	"github.com/neopen/neoflow/internal/platform/httpx"
	"github.com/neopen/neoflow/internal/platform/metrics"
	"github.com/neopen/neoflow/internal/version"
)

// Deps 是路由所需的依赖集合。
type Deps struct {
	Logger        *slog.Logger
	Health        *health.Service
	Version       version.Info
	ContractCount int
	Workflows     WorkflowService
	Runs          RunService
	Recoveries    RecoveryService
	ResolveTenant func(*http.Request) (string, error)
	Metrics       *metrics.Registry
}

// NewRouter 装配路由与中间件。
func NewRouter(deps Deps) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handleLiveness)
	mux.HandleFunc("GET /readyz", handleReadiness(deps.Health))
	mux.HandleFunc("GET /version", handleVersion(deps))
	mux.HandleFunc("GET /metrics", handleMetrics(deps.Metrics))
	registerWorkflowRoutes(mux, deps)
	registerRunRoutes(mux, deps)
	registerRecoveryRoutes(mux, deps)
	mux.HandleFunc("/", handleNotFound)

	var handler http.Handler = mux
	handler = httpx.LogRequests(deps.Logger)(handler)
	handler = httpx.Recover(deps.Logger)(handler)
	return handler
}

func handleLiveness(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": health.StatusOK})
}

func handleReadiness(service *health.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		report := service.Check(r.Context())
		status := http.StatusOK
		if report.Status != health.StatusOK {
			status = http.StatusServiceUnavailable
		}
		httpx.WriteJSON(w, status, report)
	}
}

func handleVersion(deps Deps) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, http.StatusOK, struct {
			version.Info
			Contracts int `json:"contract_schemas"`
		}{Info: deps.Version, Contracts: deps.ContractCount})
	}
}

func handleMetrics(registry *metrics.Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if registry == nil {
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_ = registry.WritePrometheus(w)
	}
}

func handleNotFound(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteError(w, http.StatusNotFound, "not_found", "resource not found")
}
