package main

import (
	"fmt"
	"log/slog"
	"os"

	"pulse/internal/app"
	"pulse/internal/config"
	"pulse/internal/db"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	logger := app.NewLogger()

	cfg, err := config.LoadWorkerConfig()
	if err != nil {
		logger.Error("failed to load worker configuration", slog.String("error", err.Error()))
		return fmt.Errorf("configuration error: %w", err)
	}

	return app.RunLifecycle(logger, cfg.DatabaseURL, cfg.DBMaxConns, func(database *db.DB) (app.Runner, error) {
		return app.NewWorker(cfg, database, logger)
	})
}
