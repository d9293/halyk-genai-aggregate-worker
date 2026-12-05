package aggregation

import (
	"errors"
	"fmt"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
)

var (
	// ErrTransient wraps database errors worth trying again in a new
	// transaction: connection loss, deadlock, serialization failure.
	ErrTransient = errors.New("temporary database error")
	// ErrHistoryFromChanged: HISTORY_FROM differs from the stored history start.
	// Fixing it needs a maintenance procedure, not a retry.
	ErrHistoryFromChanged = errors.New("HISTORY_FROM differs from the stored history start")
	// ErrContinuity: the day is not the next unprocessed day; days are never skipped.
	ErrContinuity = errors.New("day is not the next day to process")
	// ErrIntegrity: the day journal and the state disagree. Data is never added
	// a second time to resolve it.
	ErrIntegrity = errors.New("day journal and aggregation state disagree")
	// ErrBusy: another aggregation holds the worker lock.
	ErrBusy = errors.New("another aggregation is running")
	// ErrNotBootstrapped: rebuild-year needs the initial history first.
	ErrNotBootstrapped = errors.New("initial history is not prepared yet")
	// ErrCommandLost: a claimed command was reclaimed by another worker
	// (taken for stale) before this one recorded the outcome.
	ErrCommandLost = errors.New("command was reclaimed by another worker")
	// ErrYearNotCovered: the year has no processed days.
	ErrYearNotCovered = errors.New("year is outside the processed range")
)

// QualityError: the source period failed a critical quality check
// (docs/backend-tech-spec.md, 7). Nothing was published.
type QualityError struct {
	From    domain.Date
	Through domain.Date
	Stats   domain.StageStats
}

func (e *QualityError) Error() string {
	return fmt.Sprintf("source quality check failed for %s..%s: %d rows with a NaN or Infinity amount",
		e.From, e.Through, e.Stats.InvalidAmountRows)
}

// Timeouts are set locally in each worker transaction.
type Timeouts struct {
	Lock      time.Duration
	Statement time.Duration
}

// DayInput is one ProcessDay call.
type DayInput struct {
	Day domain.Date
	// HistoryFrom and BootstrapThrough are stored when the state is not
	// initialized yet; afterwards HistoryFrom must match the stored one.
	HistoryFrom      domain.Date
	BootstrapThrough domain.Date
	Timeouts         Timeouts
}

type RebuildInput struct {
	Year     int
	Timeouts Timeouts
}

// RunSummary describes one catch-up run.
type RunSummary struct {
	From             domain.Date
	Through          domain.Date
	Processed        int
	AlreadyProcessed int
	// Busy: the run stopped because another aggregation was running. It is
	// not an error: a later run continues.
	Busy bool
	// Empty: processed days (part of Processed) that had no source rows.
	Empty int
	// Refilled: earlier empty days that got late data and were added.
	Refilled int
	// EmptyDays: days of the recheck window that are still empty after the
	// run, oldest first; Data Engineering may have missed them.
	EmptyDays []domain.Date
	// ProcessedThrough: the last processed day after the run.
	ProcessedThrough domain.Date
}
