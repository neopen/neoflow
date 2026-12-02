// Package app 负责依赖装配与进程生命周期管理。
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/neopen/neoflow/internal/api"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/config"
	"github.com/neopen/neoflow/internal/contracts"
	"github.com/neopen/neoflow/internal/health"
	"github.com/neopen/neoflow/internal/infrastructure/postgres"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	"github.com/neopen/neoflow/internal/version"
)

const readinessTimeout = 3 * time.Second

// App 负责装配依赖并管理进程生命周期。
type App struct {
	cfg    config.Config
	logger *slog.Logger
	server *http.Server
	pool   *pgxpool.Pool
}

// New 加载契约、建立可选数据库连接并装配 HTTP 服务。
func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (*App, error) {
	registry, err := contracts.LoadRegistry(cfg.Contracts.Dir)
	if err != nil {
		return nil, fmt.Errorf("load shared contracts: %w", err)
	}
	logger.Info("contracts loaded", "dir", registry.Dir(), "schemas", registry.SchemaCount())

	checkers := []health.Checker{contracts.NewRegistryChecker(registry)}

	var pool *pgxpool.Pool
	var workflows api.WorkflowService
	if cfg.Database.DSN != "" {
		pool, err = postgres.NewPool(ctx, cfg.Database.DSN, cfg.Database.MaxConns, cfg.Database.ConnectTimeout.Std())
		if err != nil {
			return nil, err
		}
		checkers = append(checkers, postgres.NewPoolChecker(pool))

		transactor := postgres.NewTransactor(pool)
		workflows, err = workflowapp.NewService(transactor, idgen.UUIDv7{}, clock.System{})
		if err != nil {
			pool.Close()
			return nil, fmt.Errorf("create workflow service: %w", err)
		}
		logger.Info("database connected", "max_conns", cfg.Database.MaxConns)
	} else {
		logger.Warn("database dsn not configured; workflow API disabled and readiness excludes database")
	}

	server := &http.Server{
		Addr: cfg.Server.Addr,
		Handler: api.NewRouter(api.Deps{
			Logger:        logger,
			Health:        health.New(readinessTimeout, checkers...),
			Version:       version.Get(),
			ContractCount: registry.SchemaCount(),
			Workflows:     workflows,
			ResolveTenant: api.HeaderTenantResolver(api.TenantHeader),
		}),
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Std(),
		ReadTimeout:       cfg.Server.ReadTimeout.Std(),
		WriteTimeout:      cfg.Server.WriteTimeout.Std(),
		IdleTimeout:       cfg.Server.IdleTimeout.Std(),
	}

	return &App{cfg: cfg, logger: logger, server: server, pool: pool}, nil
}

// Run 启动 HTTP 服务并阻塞到收到退出信号或服务异常。
func (a *App) Run(ctx context.Context) error {
	defer a.close()

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- a.server.ListenAndServe()
	}()
	a.logger.Info("neoflow started", "addr", a.cfg.Server.Addr, "version", version.Version)

	select {
	case <-ctx.Done():
		a.logger.Info("shutdown requested")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Server.ShutdownTimeout.Std())
		defer cancel()
		if err := a.server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown http server: %w", err)
		}
		return nil
	case err := <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("http server: %w", err)
	}
}

func (a *App) close() {
	if a.pool != nil {
		a.pool.Close()
	}
}
