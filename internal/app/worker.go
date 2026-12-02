package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"pulse/internal/checker"
	"pulse/internal/config"
	"pulse/internal/db"
	"pulse/internal/scheduler"
	"pulse/internal/store"
)

// WorkerService composes and runs the background scheduler, worker pool, HTTP checker, and retention loop.
type WorkerService struct {
	cfg       *config.WorkerConfig
	logger    *slog.Logger
	scheduler *scheduler.Scheduler
}

// NewWorker constructs a WorkerService wired with PostgreSQL persistence, SSRF-safe HTTP checker,
// scheduler ticker, fixed worker pool, and retention cleanup loop.
func NewWorker(cfg *config.WorkerConfig, database *db.DB, logger *slog.Logger) (*WorkerService, error) {
	if cfg == nil {
		return nil, errors.New("app: worker config must not be nil")
	}
	if database == nil || database.Pool() == nil {
		return nil, errors.New("app: database pool must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	dataStore := store.New(database.Pool())
	httpChecker := checker.NewChecker(checker.NewSafeDialer())

	sched, err := scheduler.New(
		dataStore,
		httpChecker,
		cfg.WorkerCount,
		cfg.SchedulerPollInterval,
		logger,
	)
	if err != nil {
		return nil, fmt.Errorf("app: failed to initialize scheduler: %w", err)
	}

	return &WorkerService{
		cfg:       cfg,
		logger:    logger,
		scheduler: sched,
	}, nil
}

// Run starts the scheduler, worker pool, and retention loop until ctx is canceled.
func (w *WorkerService) Run(ctx context.Context) error {
	w.logger.Info("pulse worker service initialized",
		slog.Any("config", w.cfg),
	)

	w.logger.Info("pulse worker service running; awaiting termination signal")
	if err := w.scheduler.Run(ctx); err != nil {
		return fmt.Errorf("scheduler error: %w", err)
	}

	w.logger.Info("pulse worker service shutting down gracefully")
	return nil
}
