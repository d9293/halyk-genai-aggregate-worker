// Package aggregation prepares the yearly payment sums from the source:
// catch-up processes every day up to yesterday and refills recent empty days
// that got data later, rebuild-year
// recomputes a whole year on a command from the API app
// (docs/backend-tech-spec.md, 8-11).
package aggregation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
)

//go:generate go run github.com/matryer/moq@v0.5.1 -out aggregation_repo_mock_test.go . aggregationRepo

type aggregationRepo interface {
	State(ctx context.Context) (domain.State, error)
	// ProcessDay publishes one day atomically: yearly sums, journal and state.
	// A day already in the journal returns DayAlreadyProcessed and changes
	// nothing; a held worker lock returns DayBusy.
	ProcessDay(ctx context.Context, in DayInput) (domain.DayResult, error)
	// EmptyDays lists the journaled days from `from` on with no source rows.
	EmptyDays(ctx context.Context, from domain.Date) ([]domain.Date, error)
	// RefillDay adds the rows of a day that was processed empty and has data
	// now; DayStillEmpty when it still has none.
	RefillDay(ctx context.Context, in DayInput) (domain.DayResult, error)
	// RebuildYear replaces one year with a recomputation from the source.
	RebuildYear(ctx context.Context, in RebuildInput) (domain.RebuildResult, error)

	// ClaimCommand marks the oldest open command as running; ok is false
	// when there is none. A command running longer than staleAfter is
	// claimed again.
	ClaimCommand(ctx context.Context, staleAfter time.Duration) (cmd domain.Command, ok bool, err error)
	CompleteCommand(ctx context.Context, id string, res domain.RebuildResult) error
	FailCommand(ctx context.Context, id, reason string) error
	// ReleaseCommand puts a claimed command back in the queue.
	ReleaseCommand(ctx context.Context, id, reason string) error
}

type Config struct {
	HistoryFrom domain.Date
	Location    *time.Location
	// RecheckDays: empty days among the last RecheckDays days (up to
	// yesterday) are checked again on every catch-up and filled if the
	// source has rows for them now. 0 turns rechecking off.
	RecheckDays    int
	DayTimeout     time.Duration
	RebuildTimeout time.Duration
	LockTimeout    time.Duration
	Attempts       int
	RetryDelay     time.Duration
	// Now is time.Now unless a test replaces it.
	Now func() time.Time
}

type UseCase struct {
	repo aggregationRepo
	cfg  Config
}

func NewUseCase(repo aggregationRepo, cfg Config) *UseCase {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &UseCase{repo: repo, cfg: cfg}
}

// LastDay is the last day catch-up may process: yesterday in the business
// time zone. Today is never processed, its partition may still be filling.
func (u *UseCase) LastDay() domain.Date {
	return domain.DateOf(u.cfg.Now(), u.cfg.Location).AddDays(-1)
}

func (u *UseCase) State(ctx context.Context) (domain.State, error) {
	return u.repo.State(ctx)
}

// CatchUp gives Data Engineering a one-day buffer: it processes every
// unprocessed day up to yesterday, in order, and never waits. A day without
// source rows is recorded empty. Before that, empty days of the last
// RecheckDays days are checked again: if their data arrived late (several
// days uploaded at once), it is added now. Adding to an empty day cannot
// double count, since it contributed nothing before.
func (u *UseCase) CatchUp(ctx context.Context) (RunSummary, error) {
	last := u.LastDay()
	state, err := u.repo.State(ctx)
	if err != nil {
		return RunSummary{}, fmt.Errorf("read state: %w", err)
	}
	if state.Initialized() && !state.HistoryFrom.Equal(u.cfg.HistoryFrom) {
		return RunSummary{}, fmt.Errorf("%w: stored %s, configured %s", ErrHistoryFromChanged, state.HistoryFrom, u.cfg.HistoryFrom)
	}

	next := u.cfg.HistoryFrom
	if state.Initialized() {
		next = state.NextDay()
	}
	recheckFrom := last.AddDays(1 - u.cfg.RecheckDays)
	summary := RunSummary{From: next, Through: last, ProcessedThrough: state.ProcessedThrough}
	slog.InfoContext(ctx, "aggregation run started", "startedAt", u.stamp(time.Now()),
		"from", next, "through", last, "recheckFrom", recheckFrom,
		"processedThrough", state.ProcessedThrough, "dataVersion", state.DataVersion)

	if state.Initialized() && u.cfg.RecheckDays > 0 {
		if err := u.recheck(ctx, recheckFrom, &summary); err != nil || summary.Busy {
			return summary, err
		}
	}

	for day := next; !day.After(last); day = day.AddDays(1) {
		// A stop signal between days keeps everything published so far.
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		res, err := u.withRetry(ctx, "day", u.repo.ProcessDay, u.dayInput(day, last))
		if err != nil {
			return summary, fmt.Errorf("day %s: %w", day, err)
		}
		switch res.Status {
		case domain.DayBusy:
			slog.InfoContext(ctx, "another aggregation is running; stopping, a later run continues", "day", day)
			summary.Busy = true
			return summary, nil
		case domain.DayAlreadyProcessed:
			summary.AlreadyProcessed++
		case domain.DayProcessed:
			summary.Processed++
			if res.Stats.SourceRows == 0 {
				summary.Empty++
				if !day.Before(recheckFrom) {
					summary.EmptyDays = append(summary.EmptyDays, day)
				}
				slog.WarnContext(ctx, "day has no source rows; recorded empty, rechecked on later runs",
					"day", day, "recheckDays", u.cfg.RecheckDays)
			}
		}
		summary.ProcessedThrough = day
	}
	return summary, nil
}

// recheck refills the empty days from `from` on that have source rows now.
func (u *UseCase) recheck(ctx context.Context, from domain.Date, summary *RunSummary) error {
	days, err := u.repo.EmptyDays(ctx, from)
	if err != nil {
		return fmt.Errorf("read empty days: %w", err)
	}
	for _, day := range days {
		if err := ctx.Err(); err != nil {
			return err
		}
		res, err := u.withRetry(ctx, "refill", u.repo.RefillDay, u.dayInput(day, day))
		if err != nil {
			return fmt.Errorf("refill %s: %w", day, err)
		}
		switch res.Status {
		case domain.DayBusy:
			summary.Busy = true
			return nil
		case domain.DayStillEmpty:
			summary.EmptyDays = append(summary.EmptyDays, day)
		case domain.DayProcessed:
			summary.Refilled++
			slog.InfoContext(ctx, "empty day got late data; added", "day", day,
				"sourceRows", res.Stats.SourceRows, "dataVersion", res.DataVersion)
		}
	}
	return nil
}

func (u *UseCase) dayInput(day, bootstrapThrough domain.Date) DayInput {
	return DayInput{
		Day:              day,
		HistoryFrom:      u.cfg.HistoryFrom,
		BootstrapThrough: bootstrapThrough,
		Timeouts:         Timeouts{Lock: u.cfg.LockTimeout, Statement: u.cfg.DayTimeout},
	}
}

// withRetry runs one day operation, trying again after temporary database
// errors. A retry is safe: both operations check the journal first, so one
// whose commit succeeded but was not confirmed comes back as already done.
func (u *UseCase) withRetry(ctx context.Context, op string, run func(context.Context, DayInput) (domain.DayResult, error), in DayInput) (domain.DayResult, error) {
	for attempt := 1; ; attempt++ {
		started := time.Now()
		dayCtx, cancel := context.WithTimeout(ctx, u.cfg.DayTimeout)
		res, err := run(dayCtx, in)
		cancel()
		duration := time.Since(started)

		if err == nil {
			slog.InfoContext(ctx, op+" done",
				"day", in.Day, "status", res.Status,
				"sourceRows", res.Stats.SourceRows, "aggregateRows", res.Stats.AggregateRows,
				"dataVersion", res.DataVersion,
				"duration", duration, "attempt", attempt)
			return res, nil
		}

		slog.ErrorContext(ctx, op+" failed",
			"day", in.Day, "errorClass", errorClass(err), "error", err,
			"duration", duration, "attempt", attempt)
		if !errors.Is(err, ErrTransient) || attempt >= u.cfg.Attempts || ctx.Err() != nil {
			return domain.DayResult{}, err
		}
		if err := sleep(ctx, backoff(u.cfg.RetryDelay, attempt)); err != nil {
			return domain.DayResult{}, err
		}
	}
}

// RebuildYear recomputes one processed year from the source and replaces it
// in one transaction. RunCommands calls it for rebuild_year commands.
func (u *UseCase) RebuildYear(ctx context.Context, year int) (domain.RebuildResult, error) {
	ctx, cancel := context.WithTimeout(ctx, u.cfg.RebuildTimeout)
	defer cancel()

	started := time.Now()
	slog.InfoContext(ctx, "rebuild-year started", "year", year, "startedAt", u.stamp(started))
	res, err := u.repo.RebuildYear(ctx, RebuildInput{
		Year:     year,
		Timeouts: Timeouts{Lock: u.cfg.LockTimeout, Statement: u.cfg.RebuildTimeout},
	})
	if err != nil {
		finished := time.Now()
		slog.ErrorContext(ctx, "rebuild-year failed", "year", year,
			"startedAt", u.stamp(started), "finishedAt", u.stamp(finished),
			"duration", finished.Sub(started).Round(time.Millisecond).String(),
			"errorClass", errorClass(err), "error", err)
		return domain.RebuildResult{}, err
	}
	finished := time.Now()
	slog.InfoContext(ctx, "rebuild-year done",
		"year", year, "startedAt", u.stamp(started), "finishedAt", u.stamp(finished),
		"duration", finished.Sub(started).Round(time.Millisecond).String(),
		"from", res.From, "through", res.Through,
		"sourceRows", res.Stats.SourceRows, "aggregateRows", res.Stats.AggregateRows,
		"dataVersion", res.DataVersion)
	return res, nil
}

// stamp formats t in the business time zone for the logs.
func (u *UseCase) stamp(t time.Time) string {
	if u.cfg.Location == nil {
		return t.Format(time.RFC3339)
	}
	return t.In(u.cfg.Location).Format(time.RFC3339)
}

// backoff is base, 2×base, 4×base, ... plus up to 20% jitter.
func backoff(base time.Duration, attempt int) time.Duration {
	d := base << (attempt - 1)
	if jitter := int64(d) / 5; jitter > 0 {
		d += time.Duration(rand.Int64N(jitter))
	}
	return d
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// errorClass is the log field that groups failures for monitoring.
func errorClass(err error) string {
	var quality *QualityError
	switch {
	case errors.As(err, &quality):
		return "quality"
	case errors.Is(err, ErrTransient):
		return "transient"
	case errors.Is(err, ErrContinuity), errors.Is(err, ErrIntegrity):
		return "integrity"
	case errors.Is(err, ErrHistoryFromChanged):
		return "config"
	case errors.Is(err, ErrYearNotCovered), errors.Is(err, ErrNotBootstrapped):
		return "request"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "internal"
	}
}
