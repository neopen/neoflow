// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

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
	controlapp "github.com/neopen/neoflow/internal/application/control"
	executionapp "github.com/neopen/neoflow/internal/application/execution"
	outboxapp "github.com/neopen/neoflow/internal/application/outbox"
	"github.com/neopen/neoflow/internal/application/ports"
	recoveryapp "github.com/neopen/neoflow/internal/application/recovery"
	registryapp "github.com/neopen/neoflow/internal/application/registry"
	schedulerapp "github.com/neopen/neoflow/internal/application/scheduler"
	workflowapp "github.com/neopen/neoflow/internal/application/workflow"
	"github.com/neopen/neoflow/internal/config"
	"github.com/neopen/neoflow/internal/contracts"
	"github.com/neopen/neoflow/internal/health"
	"github.com/neopen/neoflow/internal/infrastructure/postgres"
	"github.com/neopen/neoflow/internal/infrastructure/redisstream"
	"github.com/neopen/neoflow/internal/messaging"
	checkpointmsg "github.com/neopen/neoflow/internal/messaging/checkpoint"
	controlmsg "github.com/neopen/neoflow/internal/messaging/control"
	executionmsg "github.com/neopen/neoflow/internal/messaging/execution"
	inventorymsg "github.com/neopen/neoflow/internal/messaging/inventory"
	leasemsg "github.com/neopen/neoflow/internal/messaging/lease"
	recoverymsg "github.com/neopen/neoflow/internal/messaging/recovery"
	registrymsg "github.com/neopen/neoflow/internal/messaging/registry"
	"github.com/neopen/neoflow/internal/platform/clock"
	"github.com/neopen/neoflow/internal/platform/idgen"
	platformmetrics "github.com/neopen/neoflow/internal/platform/metrics"
	"github.com/neopen/neoflow/internal/protocol"
	"github.com/neopen/neoflow/internal/version"
)

const readinessTimeout = 3 * time.Second

// App 负责装配依赖并管理进程生命周期。
type App struct {
	cfg           config.Config
	logger        *slog.Logger
	server        *http.Server
	pool          *pgxpool.Pool
	transport     ports.Transport
	subscriptions []subscription
	scheduler     *schedulerapp.Service
	execution     *executionapp.Service
	control       *controlapp.Service
	registry      *registryapp.Service
	recovery      *recoveryapp.Service
	publisher     *outboxapp.Publisher
}

type subscription struct {
	spec    ports.Subscription
	handler ports.Handler
}

// New 加载契约、建立可选数据库连接并装配 HTTP 服务。
func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (*App, error) {
	registry, err := contracts.LoadRegistryWithOptions(contracts.LoadOptions{
		Dir:      cfg.Contracts.Dir,
		Profile:  cfg.Contracts.Profile,
		BaseURL:  cfg.Contracts.BaseURL,
		Version:  cfg.Contracts.Version,
		CacheDir: cfg.Contracts.CacheDir,
		Context:  ctx,
	})
	if err != nil {
		return nil, fmt.Errorf("load shared contracts: %w", err)
	}
	logger.Info(
		"contracts loaded",
		"dir", registry.Dir(),
		"profile", registry.Profile(),
		"contract_version", registry.ContractVersion(),
		"schemas", registry.SchemaCount(),
	)

	metricsRegistry := platformmetrics.NewRegistry()
	checkers := []health.Checker{contracts.NewRegistryChecker(registry)}

	var pool *pgxpool.Pool
	var workflows *workflowapp.Service
	var transport ports.Transport
	var subscriptions []subscription
	var schedulerService *schedulerapp.Service
	var executionService *executionapp.Service
	var controlService *controlapp.Service
	var registryService *registryapp.Service
	var recoveryService *recoveryapp.Service
	var publisher *outboxapp.Publisher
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
		workflows = workflows.WithContractVersion(registry.ContractVersion())
		logger.Info("database connected", "max_conns", cfg.Database.MaxConns)

		if cfg.Transport.Redis.URL != "" {
			schedulerService, err = schedulerapp.NewService(
				transactor, idgen.UUIDv7{}, clock.System{}, registry.ContractVersion(), schedulerapp.DefaultOptions())
			if err != nil {
				pool.Close()
				return nil, fmt.Errorf("create scheduler service: %w", err)
			}
			schedulerService = schedulerService.WithLogger(logger)

			recoveryService, err = recoveryapp.NewService(transactor, idgen.UUIDv7{}, clock.System{}, schedulerService)
			if err != nil {
				pool.Close()
				return nil, fmt.Errorf("create recovery service: %w", err)
			}

			var checker health.Checker
			transport, checker, subscriptions, executionService, controlService, registryService, err = newTransport(
				cfg, logger, registry, transactor, recoveryService)
			if err != nil {
				pool.Close()
				return nil, err
			}
			recoveryService = recoveryService.WithRunAborter(executionService)
			checkers = append(checkers, checker)
			logger.Info("redis transport enabled",
				"prefix", cfg.Transport.Redis.Prefix,
				"consumer_group", cfg.Transport.Redis.ConsumerGroup,
				"topics", len(subscriptions))

			publisher, err = outboxapp.NewPublisher(transactor, transport, clock.System{}, 100)
			if err != nil {
				pool.Close()
				return nil, fmt.Errorf("create outbox publisher: %w", err)
			}
			publisher = publisher.WithMetrics(metricsRegistry)
		}
	} else {
		if cfg.Transport.Redis.URL != "" {
			return nil, errors.New("redis transport requires a database dsn for inbox and worker registry")
		}
		logger.Warn("database dsn not configured; workflow API disabled and readiness excludes database")
	}

	var workflowAPI api.WorkflowService
	var runAPI api.RunService
	if workflows != nil {
		workflowAPI = workflows
		runAPI = workflows
	}
	var recoveryAPI api.RecoveryService
	if recoveryService != nil {
		recoveryAPI = recoveryService
	}

	server := &http.Server{
		Addr: cfg.Server.Addr,
		Handler: api.NewRouter(api.Deps{
			Logger:        logger,
			Health:        health.New(readinessTimeout, checkers...),
			Version:       version.Get(),
			ContractCount: registry.SchemaCount(),
			Workflows:     workflowAPI,
			Runs:          runAPI,
			Recoveries:    recoveryAPI,
			ResolveTenant: api.HeaderTenantResolver(api.TenantHeader),
			Metrics:       metricsRegistry,
		}),
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout.Std(),
		ReadTimeout:       cfg.Server.ReadTimeout.Std(),
		WriteTimeout:      cfg.Server.WriteTimeout.Std(),
		IdleTimeout:       cfg.Server.IdleTimeout.Std(),
	}

	return &App{
		cfg:           cfg,
		logger:        logger,
		server:        server,
		pool:          pool,
		transport:     transport,
		subscriptions: subscriptions,
		scheduler:     schedulerService,
		execution:     executionService,
		control:       controlService,
		registry:      registryService,
		recovery:      recoveryService,
		publisher:     publisher,
	}, nil
}

func newTransport(cfg config.Config, logger *slog.Logger, registry *contracts.Registry, tx ports.Transactor, recoveryService *recoveryapp.Service) (ports.Transport, health.Checker, []subscription, *executionapp.Service, *controlapp.Service, *registryapp.Service, error) {
	redisCfg := cfg.Transport.Redis
	client, err := redisstream.NewClient(redisCfg.URL, redisstream.ClientOptions{
		PoolSize:     redisCfg.PoolSize,
		DialTimeout:  redisCfg.DialTimeout.Std(),
		ReadTimeout:  redisCfg.ReadTimeout.Std(),
		WriteTimeout: redisCfg.WriteTimeout.Std(),
	})
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	transport, err := redisstream.New(client, redisstream.Options{
		Prefix:        redisCfg.Prefix,
		Environment:   cfg.Environment,
		ConsumerGroup: redisCfg.ConsumerGroup,
		ConsumerName:  redisCfg.ConsumerName,
		MaxLen:        redisCfg.StreamMaxLen,
		ClaimMinIdle:  redisCfg.ClaimMinIdle.Std(),
		ReadBlock:     redisCfg.ReadBlock.Std(),
		Reconnect:     2 * time.Second,
		Batch:         redisCfg.DeliveryBatch,
		MaxDeliveries: redisCfg.MaxDeliveries,
		Logger:        logger,
	})
	if err != nil {
		_ = client.Close()
		return nil, nil, nil, nil, nil, nil, err
	}

	service, err := registryapp.NewService(tx, clock.System{})
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	handler, err := registrymsg.NewHandler(service, transport, registry, idgen.UUIDv7{}, clock.System{}, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	executionService, err := executionapp.NewService(tx, idgen.UUIDv7{}, clock.System{})
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	executionService = executionService.WithLogger(logger)
	executionService = executionService.WithDefaultTimeout(schedulerapp.DefaultOptions().TaskTimeout)
	executionHandler, err := executionmsg.NewHandler(executionService, registry, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	leaseHandler, err := leasemsg.NewHandler(executionService, registry, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	controlService, err := controlapp.NewService(tx, clock.System{}, executionService)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	controlHandler, err := controlmsg.NewHandler(controlService, registry, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	checkpointHandler, err := checkpointmsg.NewHandler(recoveryService, registry, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	recoveryHandler, err := recoverymsg.NewHandler(recoveryService, registry, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}
	inventoryHandler, err := inventorymsg.NewHandler(recoveryService, registry, logger)
	if err != nil {
		_ = transport.Close(context.Background())
		return nil, nil, nil, nil, nil, nil, err
	}

	subscriptions := []subscription{
		{
			spec:    ports.Subscription{Topic: protocol.TopicRuntimeRegisterIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, handler.HandleRegistration),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicRuntimeHeartbeatIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, handler.HandleHeartbeat),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicRuntimeInventoryIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, inventoryHandler.Handle),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionAssignmentIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, executionHandler.HandleAcknowledgement),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionProgressIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, executionHandler.HandleProgress),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionResultIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, executionHandler.HandleResult),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionControlIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, controlHandler.Handle),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionCheckpointIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, checkpointHandler.Handle),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionRecoveryIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, recoveryHandler.Handle),
		},
		{
			spec:    ports.Subscription{Topic: protocol.TopicExecutionLeaseRenewalIn, ConsumerGroup: redisCfg.ConsumerGroup},
			handler: messaging.WithInbox(tx, leaseHandler.Handle),
		},
	}
	return transport, redisstream.NewChecker(client), subscriptions, executionService, controlService, service, nil
}

// Run 启动 HTTP 服务与消息消费，并阻塞到退出信号或服务异常。
func (a *App) Run(ctx context.Context) error {
	defer a.close()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- a.server.ListenAndServe()
	}()

	consumerErr := make(chan error, len(a.subscriptions))
	for _, sub := range a.subscriptions {
		current := sub
		go func() {
			if err := a.transport.Subscribe(runCtx, current.spec, current.handler); err != nil {
				consumerErr <- fmt.Errorf("subscribe %s: %w", current.spec.Topic, err)
			}
		}()
	}
	if a.scheduler != nil {
		go a.runScheduler(runCtx)
	}
	if a.execution != nil {
		go a.runAssignmentExpiry(runCtx)
		go a.runLeaseExpiry(runCtx)
		go a.runExecutionTimeout(runCtx)
		go a.runControlExpiry(runCtx)
		go a.runWorkerExpiry(runCtx)
	}
	if a.recovery != nil {
		go a.runCheckpointReconciliation(runCtx)
	}
	if a.publisher != nil {
		go a.runPublisher(runCtx)
	}
	a.logger.Info("neoflow started",
		"addr", a.cfg.Server.Addr,
		"version", version.Version,
		"subscriptions", len(a.subscriptions))

	select {
	case <-ctx.Done():
		a.logger.Info("shutdown requested")
		cancel()
		return a.shutdownServer()
	case err := <-serverErr:
		cancel()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("http server: %w", err)
	case err := <-consumerErr:
		cancel()
		_ = a.shutdownServer()
		return err
	}
}

func (a *App) runScheduler(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			assigned, err := a.scheduler.DispatchOnce(ctx)
			if err != nil {
				a.logger.Warn("scheduler dispatch failed", "error", err)
				continue
			}
			if assigned > 0 {
				a.logger.Debug("nodes assigned", "count", assigned)
			}
		}
	}
}

func (a *App) runAssignmentExpiry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			expired, err := a.execution.ExpirePendingAssignments(ctx, 100)
			if err != nil {
				a.logger.Warn("assignment expiry scan failed", "error", err)
				continue
			}
			if expired > 0 {
				a.logger.Warn("assignments expired before acknowledgement", "count", expired)
			}
		}
	}
}

func (a *App) runLeaseExpiry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			expired, err := a.execution.ExpireStaleLeases(ctx, 100)
			if err != nil {
				a.logger.Warn("lease expiry scan failed", "error", err)
				continue
			}
			if expired > 0 {
				a.logger.Warn("stale leases expired", "count", expired)
			}
		}
	}
}

func (a *App) runExecutionTimeout(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			timedOut, err := a.execution.ExpireTimedOutNodes(ctx, 100)
			if err != nil {
				a.logger.Warn("execution timeout scan failed", "error", err)
				continue
			}
			if timedOut > 0 {
				a.logger.Warn("execution timeouts expired", "count", timedOut)
			}
		}
	}
}

func (a *App) runControlExpiry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			expired, err := a.control.ExpireStaleControls(ctx, 100)
			if err != nil {
				a.logger.Warn("control expiry scan failed", "error", err)
				continue
			}
			if expired > 0 {
				a.logger.Warn("stale controls expired", "count", expired)
			}
		}
	}
}

func (a *App) runWorkerExpiry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			expired, err := a.registry.ExpireStaleWorkers(ctx, 100)
			if err != nil {
				a.logger.Warn("worker health scan failed", "error", err)
				continue
			}
			if len(expired) == 0 {
				continue
			}
			a.logger.Warn("workers marked unavailable after heartbeat expiry", "count", len(expired))
			for _, workerInstanceID := range expired {
				summary, err := a.recovery.ReconcileWorker(ctx, workerInstanceID)
				if err != nil {
					a.logger.Warn("worker reconciliation failed",
						"worker_instance_id", workerInstanceID, "error", err)
					continue
				}
				a.logger.Warn("worker reconciled after heartbeat expiry",
					"worker_instance_id", workerInstanceID,
					"assignments", summary.Assignments,
					"requeued", summary.Requeued,
					"manual", summary.Manual,
					"aborted", summary.Aborted,
					"failed", summary.Failed)
			}
		}
	}
}

func (a *App) runCheckpointReconciliation(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			summary, err := a.recovery.ReconcileCheckpoints(ctx, 100)
			if err != nil {
				a.logger.Warn("checkpoint reconciliation failed", "error", err)
				continue
			}
			if summary.Expired > 0 {
				a.logger.Warn("terminal checkpoints expired",
					"expired", summary.Expired, "active", summary.Active)
			}
		}
	}
}

func (a *App) runPublisher(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			published, err := a.publisher.PublishOnce(ctx)
			if err != nil {
				a.logger.Warn("outbox publish failed", "published", published, "error", err)
				continue
			}
			if published > 0 {
				a.logger.Debug("outbox messages published", "count", published)
			}
		}
	}
}

func (a *App) shutdownServer() error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), a.cfg.Server.ShutdownTimeout.Std())
	defer cancel()
	if err := a.server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown http server: %w", err)
	}
	return nil
}

func (a *App) close() {
	if a.transport != nil {
		_ = a.transport.Close(context.Background())
	}
	if a.pool != nil {
		a.pool.Close()
	}
}
