// Package app wires the worker: a health server for the liveness probe, the
// database, migrations and the loop that runs catch-up on a schedule and
// executes commands from the API app.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/config"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/repository/postgres"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
	"github.com/d9293/halyk-genai-aggregate-worker/schema/postgresql/migration"
)

// Run works until ctx is cancelled (SIGTERM). Any number of replicas is safe:
// the worker lock lets one process days at a time, and a command is claimed
// by one worker only.
func Run(ctx context.Context, cfg config.Config) error {
	health := &workerHealth{started: time.Now()}
	server := &http.Server{
		Addr:              ":" + cfg.Worker.HealthPort,
		Handler:           health,
		ReadHeaderTimeout: 5 * time.Second,
	}

	// The health server starts before migrations and the first run, so a long
	// initial history never fails the liveness probe.
	fatal := make(chan error, 1)
	go func() {
		slog.Info("health server started", "port", cfg.Worker.HealthPort)
		fatal <- fmt.Errorf("health server: %w", server.ListenAndServe())
	}()

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- work(workCtx, cfg, health) }()

	var err error
	select {
	case err = <-done:
	case err = <-fatal:
		cancel()
		<-done
	}

	shutdownCtx, stop := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer stop()
	if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil && !errors.Is(shutdownErr, http.ErrServerClosed) {
		slog.Error("shutdown health server", "error", shutdownErr)
	}

	// A stop signal is a clean end: published days are kept, a running
	// command went back to the queue, and the next start continues.
	if errors.Is(err, context.Canceled) {
		slog.Info("stopped by signal; progress so far is kept")
		return nil
	}
	return err
}

// work connects, applies pending migrations and runs the loop.
func work(ctx context.Context, cfg config.Config, health *workerHealth) error {
	pool, err := postgres.NewPool(ctx, cfg.Postgres)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := postgres.Migrate(ctx, pool, migration.FS); err != nil {
		return fmt.Errorf("migrate database: %w", err)
	}
	slog.Info("database schema is up to date",
		"postgres", cfg.Postgres.Host+":"+cfg.Postgres.Port+"/"+cfg.Postgres.Database)

	a := cfg.Aggregation
	uc := aggregation.NewUseCase(postgres.NewAggregationRepo(pool), aggregation.Config{
		HistoryFrom:    a.HistoryFrom,
		Location:       a.Location,
		RecheckDays:    a.SourceRecheckDays,
		DayTimeout:     a.DayTimeout,
		RebuildTimeout: a.RebuildTimeout,
		LockTimeout:    a.LockTimeout,
		Attempts:       a.Attempts,
		RetryDelay:     a.RetryDelay,
	})

	w := cfg.Worker
	slog.Info("worker started",
		"interval", w.Interval, "errorInterval", w.ErrorInterval, "commandPollInterval", w.CommandPollInterval,
		"sourceRecheckDays", a.SourceRecheckDays)

	return loop(ctx, schedule{interval: w.Interval, errorInterval: w.ErrorInterval, poll: w.CommandPollInterval},
		func(ctx context.Context) error {
			started := time.Now()
			summary, err := uc.CatchUp(ctx)
			if ctx.Err() == nil {
				logCatchUp(summary, err, a.Location, started, time.Now())
				health.recordCatchUp(summary, err)
			}
			return err
		},
		func(ctx context.Context) error {
			summary, err := uc.RunCommands(ctx)
			if summary != (aggregation.CommandSummary{}) {
				slog.Info("commands handled", "done", summary.Done, "failed", summary.Failed, "released", summary.Released)
			}
			if err != nil && ctx.Err() == nil {
				slog.Error("command queue", "error", err)
			}
			return err
		},
	)
}

// logCatchUp writes one line per catch-up with its start and finish time in
// the business time zone, so a run is easy to find in the pod logs.
func logCatchUp(s aggregation.RunSummary, err error, loc *time.Location, started, finished time.Time) {
	attrs := []any{
		"startedAt", started.In(loc).Format(time.RFC3339),
		"finishedAt", finished.In(loc).Format(time.RFC3339),
		"duration", finished.Sub(started).Round(time.Millisecond).String(),
		"from", s.From, "through", s.Through,
		"processed", s.Processed, "empty", s.Empty, "refilled", s.Refilled,
		"alreadyProcessed", s.AlreadyProcessed, "busy", s.Busy,
		"processedThrough", s.ProcessedThrough,
	}
	if len(s.EmptyDays) > 0 {
		attrs = append(attrs, "emptyDays", fmt.Sprint(s.EmptyDays))
	}
	switch {
	case err != nil:
		slog.Error("catch-up stopped on error", append(attrs, "error", err)...)
	case len(s.EmptyDays) > 0:
		// Alert: recent days without source data; Data Engineering may have
		// missed them. They are filled automatically if the data arrives.
		slog.Warn("catch-up finished, recent days have no source data", attrs...)
	default:
		slog.Info("catch-up finished", attrs...)
	}
}
