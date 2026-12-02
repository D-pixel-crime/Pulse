package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"pulse/internal/store"
)

const (
	// DefaultRetentionInterval defines the periodic interval between retention cleanup passes (approx. once every 24 hours).
	DefaultRetentionInterval = 24 * time.Hour
	// DefaultRetentionPeriod defines the fixed 90-day retention duration (3x max stats window of 30 days).
	DefaultRetentionPeriod = store.DefaultRetentionPeriod
	// DefaultRetentionBatchSize defines the maximum rows deleted per batch query.
	DefaultRetentionBatchSize = store.DefaultRetentionBatchSize
)

// RetentionStore defines the persistence contract required for check-history retention cleanup.
type RetentionStore interface {
	DeleteExpiredCheckResults(ctx context.Context, cutoff time.Time, limit int) (int64, error)
}

// RetentionLoop manages periodic background deletion of expired check results.
type RetentionLoop struct {
	store  RetentionStore
	logger *slog.Logger
}

// NewRetentionLoop creates a RetentionLoop using the fixed 90-day retention, 24-hour interval,
// and 1,000-row batch size constants.
func NewRetentionLoop(retStore RetentionStore, logger *slog.Logger) (*RetentionLoop, error) {
	if retStore == nil {
		return nil, errors.New("retention store must not be nil")
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &RetentionLoop{
		store:  retStore,
		logger: logger,
	}, nil
}

// Run executes the retention cleanup once immediately at startup, then periodically on
// every tick (approx. every 24 hours), until ctx is canceled.
func (r *RetentionLoop) Run(ctx context.Context) error {
	r.logger.Info("retention loop started",
		slog.Duration("interval", DefaultRetentionInterval),
		slog.Duration("retention_period", DefaultRetentionPeriod),
		slog.Int("batch_size", DefaultRetentionBatchSize),
	)

	// Run cleanup once at startup immediately
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if _, err := r.RunPass(ctx); err != nil && ctx.Err() == nil {
		r.logger.Warn("startup retention cleanup pass encountered error", slog.String("error", err.Error()))
	}

	ticker := time.NewTicker(DefaultRetentionInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("retention loop stopped")
			return nil
		case <-ticker.C:
			if _, err := r.RunPass(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("scheduled retention cleanup pass encountered error", slog.String("error", err.Error()))
			}
		}
	}
}

// RunPass executes a single retention pass, deleting expired check results in bounded batches
// of at most DefaultRetentionBatchSize until fewer rows are returned.
// It stops immediately if ctx is canceled and returns the total number of deleted rows.
func (r *RetentionLoop) RunPass(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	cutoff := time.Now().UTC().Add(-DefaultRetentionPeriod)
	var totalDeleted int64

	for {
		if err := ctx.Err(); err != nil {
			return totalDeleted, err
		}

		deleted, err := r.store.DeleteExpiredCheckResults(ctx, cutoff, DefaultRetentionBatchSize)
		if err != nil {
			return totalDeleted, err
		}

		totalDeleted += deleted
		if deleted < int64(DefaultRetentionBatchSize) {
			break
		}
	}

	if totalDeleted > 0 {
		r.logger.Info("retention cleanup pass completed",
			slog.Int64("deleted_rows", totalDeleted),
			slog.Time("cutoff", cutoff),
		)
	}

	return totalDeleted, nil
}
