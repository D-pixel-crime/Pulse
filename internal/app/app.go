package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"pulse/internal/api"
	"pulse/internal/checker"
	"pulse/internal/config"
	"pulse/internal/db"
	"pulse/internal/scheduler"
	"pulse/internal/store"
)

// App is the root composition point for the Pulse monitoring service.
type App struct {
	cfg       *config.Config
	logger    *slog.Logger
	server    *api.Server
	scheduler *scheduler.Scheduler
}

// New creates a new App instance wired with the provided configuration, database, and logger.
func New(cfg *config.Config, database *db.DB, logger *slog.Logger) (*App, error) {
	if cfg == nil {
		return nil, errors.New("app: config must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	var readyChecker api.ReadyChecker
	var monitorRepo api.MonitorRepository
	var adminRepo api.AdminRepository
	var clientAuth api.ClientAuthenticator
	var dataStore *store.Store

	if database != nil {
		readyChecker = database
		if database.Pool() != nil {
			dataStore = store.New(database.Pool())
			monitorRepo = dataStore
			adminRepo = dataStore
			clientAuth = dataStore
		}
	}

	shutdownTimeout := api.DefaultShutdownTimeout
	server := api.NewServer(cfg.AppAddr, logger,
		api.WithAdminKey(cfg.AdminKey),
		api.WithReadyChecker(readyChecker),
		api.WithMonitorRepository(monitorRepo),
		api.WithAdminRepository(adminRepo),
		api.WithClientAuthenticator(clientAuth),
		api.WithShutdownTimeout(shutdownTimeout),
	)

	var sched *scheduler.Scheduler
	if dataStore != nil {
		httpChecker := checker.NewChecker(checker.NewSafeDialer())
		var err error
		sched, err = scheduler.New(
			dataStore,
			httpChecker,
			logger,
			scheduler.WithWorkerCount(cfg.WorkerCount),
			scheduler.WithPollInterval(cfg.SchedulerPollInterval),
			scheduler.WithShutdownTimeout(shutdownTimeout),
		)
		if err != nil {
			return nil, fmt.Errorf("app: failed to initialize scheduler: %w", err)
		}
	}

	return &App{
		cfg:       cfg,
		logger:    logger,
		server:    server,
		scheduler: sched,
	}, nil
}

// Run executes the application lifecycle, coordinating the HTTP server and background
// scheduler/worker pool until ctx is canceled or a component fails.
func (a *App) Run(ctx context.Context) error {
	a.logger.Info("pulse application initialized",
		slog.Any("config", a.cfg),
	)

	if a.scheduler == nil {
		a.logger.Info("pulse foundation running; awaiting termination signal")
		if err := a.server.Run(ctx); err != nil {
			return fmt.Errorf("server error: %w", err)
		}
		a.logger.Info("pulse application shutting down gracefully")
		return nil
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	serverErrCh := make(chan error, 1)
	schedErrCh := make(chan error, 1)

	go func() {
		serverErrCh <- a.server.Run(runCtx)
	}()

	go func() {
		schedErrCh <- a.scheduler.Run(runCtx)
	}()

	a.logger.Info("pulse running; awaiting termination signal")

	var serverErr error
	var schedErr error
	serverDone := false
	schedDone := false

	for !serverDone || !schedDone {
		select {
		case err := <-serverErrCh:
			serverDone = true
			if err != nil {
				serverErr = fmt.Errorf("server error: %w", err)
			}
			cancelRun()
		case err := <-schedErrCh:
			schedDone = true
			if err != nil {
				schedErr = fmt.Errorf("scheduler error: %w", err)
			}
			cancelRun()
		}
	}

	a.logger.Info("pulse application shutting down gracefully")

	return errors.Join(serverErr, schedErr)
}
