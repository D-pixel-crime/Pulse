package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"pulse/internal/api"
	"pulse/internal/config"
	"pulse/internal/db"
	"pulse/internal/store"
)

// APIService composes and runs the Pulse HTTP API server without any background scheduler or workers.
type APIService struct {
	cfg    *config.APIConfig
	logger *slog.Logger
	server *api.Server
}

// NewAPI constructs an APIService wired with PostgreSQL repositories and the HTTP API server.
func NewAPI(cfg *config.APIConfig, database *db.DB, logger *slog.Logger) (*APIService, error) {
	if cfg == nil {
		return nil, errors.New("app: api config must not be nil")
	}
	if database == nil || database.Pool() == nil {
		return nil, errors.New("app: database pool must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	dataStore := store.New(database.Pool())

	server := api.NewServer(cfg.AppAddr, api.RouterConfig{
		Logger:       logger,
		MonitorRepo:  dataStore,
		AdminRepo:    dataStore,
		ClientAuth:   dataStore,
		ReadyChecker: database,
		AdminKey:     cfg.AdminKey,
	})

	return &APIService{
		cfg:    cfg,
		logger: logger,
		server: server,
	}, nil
}

// Run starts the HTTP API server and blocks until ctx is canceled or the server fails.
func (a *APIService) Run(ctx context.Context) error {
	a.logger.Info("pulse api service initialized",
		slog.Any("config", a.cfg),
	)

	a.logger.Info("pulse api service running; awaiting termination signal")
	if err := a.server.Run(ctx); err != nil {
		return fmt.Errorf("server error: %w", err)
	}

	a.logger.Info("pulse api service shutting down gracefully")
	return nil
}
