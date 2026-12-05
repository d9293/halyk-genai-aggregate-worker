package domain

// State is the single row of aggregation_state: how far the prepared
// data reaches and its version (docs/backend-tech-spec.md, 6.3).
type State struct {
	// HistoryFrom is zero until the worker initializes the state.
	HistoryFrom Date
	// BootstrapThrough is the history goal fixed by the first run: the day
	// before that run (the last day it could process).
	BootstrapThrough Date
	// ProcessedThrough is the last day of the continuous processed range;
	// zero before the first day.
	ProcessedThrough  Date
	BootstrapComplete bool
	// DataVersion grows by one with every published change.
	DataVersion int64
}

// Initialized reports whether the worker has fixed HistoryFrom.
func (s State) Initialized() bool { return !s.HistoryFrom.IsZero() }

// NextDay is the only day the worker may process next: days are never skipped.
func (s State) NextDay() Date {
	if s.ProcessedThrough.IsZero() {
		return s.HistoryFrom
	}
	return s.ProcessedThrough.AddDays(1)
}

// Covers reports whether day is inside the processed range.
func (s State) Covers(day Date) bool {
	return !s.ProcessedThrough.IsZero() && !day.Before(s.HistoryFrom) && !day.After(s.ProcessedThrough)
}

// StageStats are the validate_stage counters of one prepared period. Money is
// a decimal string: it is never converted to float.
type StageStats struct {
	SourceRows    int64
	AggregateRows int64
	AmountDtTotal string
	AmountKtTotal string

	// InvalidAmountRows: rows with NaN or ±Infinity in either amount.
	InvalidAmountRows int64
}

// Invalid reports whether any critical quality check failed; the period must
// then not be published.
func (s StageStats) Invalid() bool {
	return s.InvalidAmountRows > 0
}

type DayStatus string

const (
	DayProcessed        DayStatus = "processed"
	DayAlreadyProcessed DayStatus = "already_processed"
	// DayBusy: another aggregation holds the lock; nothing was changed.
	DayBusy DayStatus = "busy"
	// DayStillEmpty: a recheck found no source rows for an empty day yet;
	// nothing was changed.
	DayStillEmpty DayStatus = "still_empty"
)

type DayResult struct {
	Day    Date
	Status DayStatus
	Stats  StageStats
	// DataVersion after the day; for busy it is unknown (0).
	DataVersion int64
}

// RebuildResult describes one rebuild-year: the year was recomputed from the
// source for [From, Through].
type RebuildResult struct {
	Year        int
	From        Date
	Through     Date
	Stats       StageStats
	DataVersion int64
}
