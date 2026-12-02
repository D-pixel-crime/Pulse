package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultAppAddr               = "127.0.0.1:8080"
	DefaultWorkerCount           = 5
	DefaultSchedulerPollInterval = 1 * time.Second
	DefaultDBMaxConns            = 5

	MinWorkerCount           = 1
	MaxWorkerCount           = 64
	MinSchedulerPollInterval = 100 * time.Millisecond
	MaxSchedulerPollInterval = 1 * time.Hour
	MinDBMaxConns            = 1
	MaxDBMaxConns            = 20

	MinAdminKeyLength = 32
)

// APIConfig holds runtime configuration for the Pulse API service.
type APIConfig struct {
	AppAddr     string `json:"app_addr"`
	DatabaseURL string `json:"database_url"`
	AdminKey    string `json:"-"`
	DBMaxConns  int    `json:"db_max_conns"`
}

// WorkerConfig holds runtime configuration for the Pulse worker service.
type WorkerConfig struct {
	DatabaseURL           string        `json:"database_url"`
	WorkerCount           int           `json:"worker_count"`
	SchedulerPollInterval time.Duration `json:"scheduler_poll_interval"`
	DBMaxConns            int           `json:"db_max_conns"`
}

// LoadAPIConfig loads API service configuration from environment variables and validates it.
func LoadAPIConfig() (*APIConfig, error) {
	cfg := &APIConfig{
		AppAddr:    DefaultAppAddr,
		DBMaxConns: DefaultDBMaxConns,
	}

	if val, ok := os.LookupEnv("APP_ADDR"); ok {
		cfg.AppAddr = strings.TrimSpace(val)
	}
	if err := loadDatabaseEnv(&cfg.DatabaseURL, &cfg.DBMaxConns); err != nil {
		return nil, err
	}
	if val, ok := os.LookupEnv("PULSE_ADMIN_KEY"); ok {
		cfg.AdminKey = strings.TrimSpace(val)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return cfg, nil
}

// LoadWorkerConfig loads worker service configuration from environment variables and validates it.
func LoadWorkerConfig() (*WorkerConfig, error) {
	cfg := &WorkerConfig{
		WorkerCount:           DefaultWorkerCount,
		SchedulerPollInterval: DefaultSchedulerPollInterval,
		DBMaxConns:            DefaultDBMaxConns,
	}

	if err := loadDatabaseEnv(&cfg.DatabaseURL, &cfg.DBMaxConns); err != nil {
		return nil, err
	}
	if val, ok := os.LookupEnv("WORKER_COUNT"); ok {
		n, err := strconv.Atoi(strings.TrimSpace(val))
		if err != nil {
			return nil, fmt.Errorf("invalid WORKER_COUNT: %w", err)
		}
		cfg.WorkerCount = n
	}
	if val, ok := os.LookupEnv("SCHEDULER_POLL_INTERVAL"); ok {
		d, err := time.ParseDuration(strings.TrimSpace(val))
		if err != nil {
			return nil, fmt.Errorf("invalid SCHEDULER_POLL_INTERVAL: %w", err)
		}
		cfg.SchedulerPollInterval = d
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return cfg, nil
}

// Validate checks all API configuration values against sensible bounds and invariants.
func (c *APIConfig) Validate() error {
	if c.AppAddr == "" {
		return errors.New("APP_ADDR must not be empty")
	}
	host, portStr, err := net.SplitHostPort(c.AppAddr)
	if err != nil {
		return fmt.Errorf("invalid APP_ADDR format (expected host:port): %w", err)
	}
	if host == "" {
		return errors.New("APP_ADDR host must not be empty")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("APP_ADDR port must be between 1 and 65535, got %q", portStr)
	}

	if err := validateDatabaseConfig(c.DatabaseURL, c.DBMaxConns); err != nil {
		return err
	}

	if c.AdminKey == "" {
		return errors.New("PULSE_ADMIN_KEY must not be empty")
	}
	if len(c.AdminKey) < MinAdminKeyLength {
		return fmt.Errorf("PULSE_ADMIN_KEY must be at least %d characters, got %d", MinAdminKeyLength, len(c.AdminKey))
	}

	return nil
}

// Validate checks all worker configuration values against sensible bounds and invariants.
func (c *WorkerConfig) Validate() error {
	if err := validateDatabaseConfig(c.DatabaseURL, c.DBMaxConns); err != nil {
		return err
	}

	if c.WorkerCount < MinWorkerCount || c.WorkerCount > MaxWorkerCount {
		return fmt.Errorf("WORKER_COUNT must be between %d and %d, got %d", MinWorkerCount, MaxWorkerCount, c.WorkerCount)
	}

	if c.SchedulerPollInterval < MinSchedulerPollInterval || c.SchedulerPollInterval > MaxSchedulerPollInterval {
		return fmt.Errorf("SCHEDULER_POLL_INTERVAL must be between %s and %s, got %s", MinSchedulerPollInterval, MaxSchedulerPollInterval, c.SchedulerPollInterval)
	}

	return nil
}

// LogValue implements slog.LogValuer to ensure sensitive fields are sanitized when logged.
func (c *APIConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("app_addr", c.AppAddr),
		slog.String("database_url", redactDatabaseURL(c.DatabaseURL)),
		slog.Int("db_max_conns", c.DBMaxConns),
	)
}

// LogValue implements slog.LogValuer to ensure sensitive fields are sanitized when logged.
func (c *WorkerConfig) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("database_url", redactDatabaseURL(c.DatabaseURL)),
		slog.Int("worker_count", c.WorkerCount),
		slog.Duration("scheduler_poll_interval", c.SchedulerPollInterval),
		slog.Int("db_max_conns", c.DBMaxConns),
	)
}

func loadDatabaseEnv(databaseURL *string, dbMaxConns *int) error {
	if val, ok := os.LookupEnv("DATABASE_URL"); ok {
		*databaseURL = strings.TrimSpace(val)
	}
	if val, ok := os.LookupEnv("DB_MAX_CONNS"); ok {
		n, err := strconv.Atoi(strings.TrimSpace(val))
		if err != nil {
			return fmt.Errorf("invalid DB_MAX_CONNS: %w", err)
		}
		*dbMaxConns = n
	}
	return nil
}

func validateDatabaseConfig(databaseURL string, dbMaxConns int) error {
	if databaseURL == "" {
		return errors.New("DATABASE_URL must not be empty")
	}
	u, err := url.Parse(databaseURL)
	if err != nil {
		return fmt.Errorf("invalid DATABASE_URL: %w", err)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return fmt.Errorf("DATABASE_URL scheme must be postgres or postgresql, got %q", u.Scheme)
	}
	if u.Host == "" {
		return errors.New("DATABASE_URL must include a host")
	}

	if dbMaxConns < MinDBMaxConns || dbMaxConns > MaxDBMaxConns {
		return fmt.Errorf("DB_MAX_CONNS must be between %d and %d, got %d", MinDBMaxConns, MaxDBMaxConns, dbMaxConns)
	}

	return nil
}

func redactDatabaseURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "[unparseable database URL]"
	}
	redacted := u.Redacted()
	parsedRedacted, err := url.Parse(redacted)
	if err != nil {
		return redacted
	}
	parsedRedacted.RawQuery = ""
	return parsedRedacted.String()
}
