// Package config is the only place that reads configuration. The app reads
// environment variables only, so swapping the .env file for the corporate
// env/Consul library later changes this package and nothing else.
package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
)

type Config struct {
	// ShutdownTimeout bounds stopping the health server.
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT,required"`
	Postgres        PostgresConfig
	Aggregation     AggregationConfig
	Worker          WorkerConfig
}

// WorkerConfig controls the schedule: catch-up at start and then on a timer
// (deployments have no Kubernetes CronJob), and the command queue poll.
type WorkerConfig struct {
	// HealthPort serves GET /health for the liveness probe.
	HealthPort string `env:"HEALTH_PORT,required"`
	// Interval is the pause after a finished run before the next one.
	Interval time.Duration `env:"WORKER_INTERVAL,required"`
	// ErrorInterval is the pause after a failed run (database down, bad source
	// data): shorter than Interval, so a fixed problem is picked up soon.
	ErrorInterval time.Duration `env:"WORKER_ERROR_INTERVAL,required"`
	// CommandPollInterval: how often aggregation_command is checked for
	// requests from the API app between catch-ups.
	CommandPollInterval time.Duration `env:"WORKER_COMMAND_POLL_INTERVAL,required"`
}

type PostgresConfig struct {
	Host     string `env:"POSTGRES_HOST,required"`
	Port     string `env:"POSTGRES_PORT,required"`
	Database string `env:"POSTGRES_DB,required"`
	User     string `env:"POSTGRES_USER,required"`
	Password string `env:"POSTGRES_PASSWORD,required"`
	SSLMode  string `env:"POSTGRES_SSL_MODE,required"`
	MaxConns int32  `env:"POSTGRES_MAX_CONNS,required"`
}

// AggregationConfig controls catch-up and rebuild-year.
type AggregationConfig struct {
	// HistoryFrom is the first day of the prepared history, always January 1.
	// Fixed in the database on the first run; changing it later is an error.
	HistoryFrom domain.Date `env:"HISTORY_FROM,required"`
	// BusinessTimezone defines calendar days and "today".
	BusinessTimezone string `env:"BUSINESS_TIMEZONE,required"`
	// SourceRecheckDays: catch-up processes every day up to yesterday and
	// records a day without source rows as empty. Empty days among the last
	// SourceRecheckDays days are checked again on every run and filled when
	// their data arrives late. 0 turns rechecking off.
	SourceRecheckDays int `env:"SOURCE_RECHECK_DAYS,required"`
	// DayTimeout bounds one day: stage, checks, upsert, journal and commit.
	DayTimeout time.Duration `env:"WORKER_DAY_TIMEOUT,required"`
	// RebuildTimeout bounds one rebuild-year.
	RebuildTimeout time.Duration `env:"WORKER_REBUILD_TIMEOUT,required"`
	// LockTimeout bounds waiting for row locks inside a worker transaction.
	LockTimeout time.Duration `env:"WORKER_LOCK_TIMEOUT,required"`
	// A day that failed on a temporary database error is tried up to Attempts
	// times in total, RetryDelay, 2×RetryDelay, ... apart.
	Attempts   int           `env:"WORKER_ATTEMPTS,required"`
	RetryDelay time.Duration `env:"WORKER_RETRY_DELAY,required"`

	// Location is BusinessTimezone, loaded by Load.
	Location *time.Location `env:"-"`
}

// Load reads the env file into the process environment, then parses the
// environment into Config. Variables already set in the environment win over
// the file.
func Load(path string) (Config, error) {
	if err := godotenv.Load(path); err != nil {
		return Config{}, fmt.Errorf("load config file %s: %w", path, err)
	}

	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}
	if err := errors.Join(cfg.Aggregation.validate(), cfg.Worker.validate()); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	cfg.Aggregation.Location, err = time.LoadLocation(cfg.Aggregation.BusinessTimezone)
	if err != nil {
		return Config{}, fmt.Errorf("config: BUSINESS_TIMEZONE: %w", err)
	}
	return cfg, nil
}

func (c AggregationConfig) validate() error {
	var errs []error
	if !c.HistoryFrom.IsJanuaryFirst() {
		errs = append(errs, fmt.Errorf("HISTORY_FROM must be January 1, got %s", c.HistoryFrom))
	}
	if c.SourceRecheckDays < 0 {
		errs = append(errs, errors.New("SOURCE_RECHECK_DAYS must not be negative"))
	}
	if c.Attempts < 1 {
		errs = append(errs, errors.New("WORKER_ATTEMPTS must be at least 1"))
	}
	for name, d := range map[string]time.Duration{
		"WORKER_DAY_TIMEOUT":     c.DayTimeout,
		"WORKER_REBUILD_TIMEOUT": c.RebuildTimeout,
		"WORKER_LOCK_TIMEOUT":    c.LockTimeout,
	} {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive", name))
		}
	}
	return errors.Join(errs...)
}

func (c WorkerConfig) validate() error {
	var errs []error
	if c.Interval <= 0 {
		errs = append(errs, errors.New("WORKER_INTERVAL must be positive"))
	}
	if c.ErrorInterval <= 0 {
		errs = append(errs, errors.New("WORKER_ERROR_INTERVAL must be positive"))
	}
	if c.CommandPollInterval <= 0 {
		errs = append(errs, errors.New("WORKER_COMMAND_POLL_INTERVAL must be positive"))
	}
	return errors.Join(errs...)
}
