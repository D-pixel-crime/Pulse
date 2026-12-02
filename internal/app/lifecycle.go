package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"pulse/internal/db"
)

// Runner represents a long-running service component with a context-bound lifecycle.
type Runner interface {
	Run(ctx context.Context) error
}

// NewLogger initializes the default structured JSON logger writing to stdout.
func NewLogger() *slog.Logger {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)
	return logger
}

// RunLifecycle connects to PostgreSQL, initializes the service via build, runs it until
// SIGINT/SIGTERM or failure, and ensures the database pool is closed on exit.
func RunLifecycle(
	logger *slog.Logger,
	databaseURL string,
	dbMaxConns int,
	build func(database *db.DB) (Runner, error),
) error {
	if logger == nil {
		logger = slog.Default()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	database, err := db.Connect(ctx, databaseURL, int32(dbMaxConns))
	if err != nil {
		logger.Error("failed to connect to database", slog.String("error", err.Error()))
		return fmt.Errorf("database connection error: %w", err)
	}
	defer database.Close()

	service, err := build(database)
	if err != nil {
		logger.Error("failed to initialize service", slog.String("error", err.Error()))
		return fmt.Errorf("service initialization error: %w", err)
	}

	if err := service.Run(ctx); err != nil {
		logger.Error("service encountered an error", slog.String("error", err.Error()))
		return fmt.Errorf("runtime error: %w", err)
	}

	return nil
}
