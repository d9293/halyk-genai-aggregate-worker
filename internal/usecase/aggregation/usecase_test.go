package aggregation

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
)

var almaty = func() *time.Location {
	loc, err := time.LoadLocation("Asia/Almaty")
	if err != nil {
		panic(err)
	}
	return loc
}()

func newTestUseCase(repo aggregationRepo, now time.Time) *UseCase {
	return NewUseCase(repo, Config{
		HistoryFrom:    domain.YearStart(2025),
		Location:       almaty,
		DayTimeout:     time.Minute,
		RebuildTimeout: time.Minute,
		LockTimeout:    time.Second,
		Attempts:       3,
		RetryDelay:     time.Millisecond,
		Now:            func() time.Time { return now },
	})
}

func processedState(through domain.Date) domain.State {
	return domain.State{
		HistoryFrom:       domain.YearStart(2025),
		BootstrapThrough:  through,
		ProcessedThrough:  through,
		BootstrapComplete: true,
		DataVersion:       10,
	}
}

func TestLastDayIsYesterdayInBusinessTimeZone(t *testing.T) {
	// 2025-03-01 20:30 UTC is already 2025-03-02 in Almaty (UTC+5): yesterday is 2025-03-01.
	uc := newTestUseCase(&aggregationRepoMock{}, time.Date(2025, 3, 1, 20, 30, 0, 0, time.UTC))
	if got, want := uc.LastDay(), domain.NewDate(2025, 3, 1); !got.Equal(want) {
		t.Fatalf("last day = %s, want %s", got, want)
	}
}

// sourceWithRows makes ProcessDay behave like a source that has rows on
// every day except the empty ones.
func sourceWithRows(empty map[string]bool, days *[]string) func(context.Context, DayInput) (domain.DayResult, error) {
	return func(_ context.Context, in DayInput) (domain.DayResult, error) {
		*days = append(*days, in.Day.String())
		res := domain.DayResult{Day: in.Day, Status: domain.DayProcessed, Stats: domain.StageStats{SourceRows: 10}}
		if empty[in.Day.String()] {
			res.Stats.SourceRows = 0
		}
		return res, nil
	}
}

func TestCatchUpRecordsEmptyDayAndContinues(t *testing.T) {
	var days []string
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 26)), nil
		},
		EmptyDaysFunc:  func(context.Context, domain.Date) ([]domain.Date, error) { return nil, nil },
		ProcessDayFunc: sourceWithRows(map[string]bool{"2025-02-28": true}, &days),
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))
	uc.cfg.RecheckDays = 7

	s, err := uc.CatchUp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// 02-28 has no data: recorded empty, the run goes on to 03-01.
	if fmt.Sprint(days) != "[2025-02-27 2025-02-28 2025-03-01]" {
		t.Fatalf("days = %v", days)
	}
	if s.Processed != 3 || s.Empty != 1 || fmt.Sprint(s.EmptyDays) != "[2025-02-28]" ||
		!s.ProcessedThrough.Equal(domain.NewDate(2025, 3, 1)) {
		t.Fatalf("summary = %+v", s)
	}
}

func TestCatchUpRefillsRecentEmptyDays(t *testing.T) {
	var refilled []string
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 3, 1)), nil
		},
		EmptyDaysFunc: func(_ context.Context, from domain.Date) ([]domain.Date, error) {
			// Yesterday is 03-01; seven days back is 02-23.
			if !from.Equal(domain.NewDate(2025, 2, 23)) {
				t.Errorf("recheck from %s, want 2025-02-23", from)
			}
			return []domain.Date{domain.NewDate(2025, 2, 25), domain.NewDate(2025, 2, 26)}, nil
		},
		RefillDayFunc: func(_ context.Context, in DayInput) (domain.DayResult, error) {
			refilled = append(refilled, in.Day.String())
			if in.Day.Equal(domain.NewDate(2025, 2, 25)) {
				// Data Engineering uploaded it late.
				return domain.DayResult{Day: in.Day, Status: domain.DayProcessed, Stats: domain.StageStats{SourceRows: 7}}, nil
			}
			return domain.DayResult{Day: in.Day, Status: domain.DayStillEmpty}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))
	uc.cfg.RecheckDays = 7

	s, err := uc.CatchUp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(refilled) != "[2025-02-25 2025-02-26]" || s.Refilled != 1 ||
		fmt.Sprint(s.EmptyDays) != "[2025-02-26]" || s.Processed != 0 {
		t.Fatalf("refilled %v, summary %+v", refilled, s)
	}
	if len(repo.ProcessDayCalls()) != 0 {
		t.Fatal("no new days to process, ProcessDay was called")
	}
}

func TestCatchUpStopsWhenRefillIsBusy(t *testing.T) {
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 27)), nil
		},
		EmptyDaysFunc: func(context.Context, domain.Date) ([]domain.Date, error) {
			return []domain.Date{domain.NewDate(2025, 2, 25)}, nil
		},
		RefillDayFunc: func(_ context.Context, in DayInput) (domain.DayResult, error) {
			return domain.DayResult{Day: in.Day, Status: domain.DayBusy}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))
	uc.cfg.RecheckDays = 7
	s, err := uc.CatchUp(context.Background())
	if err != nil || !s.Busy || len(repo.ProcessDayCalls()) != 0 {
		t.Fatalf("summary = %+v, err = %v, new days tried = %d", s, err, len(repo.ProcessDayCalls()))
	}
}

func TestCatchUpUpToDateDoesNothing(t *testing.T) {
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 3, 1)), nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))
	s, err := uc.CatchUp(context.Background())
	if err != nil || s.Processed != 0 || len(s.EmptyDays) != 0 {
		t.Fatalf("summary = %+v, err = %v", s, err)
	}
}

func TestCatchUpProcessesEveryDayUpToYesterday(t *testing.T) {
	var days []string
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 26)), nil
		},
		ProcessDayFunc: func(_ context.Context, in DayInput) (domain.DayResult, error) {
			days = append(days, in.Day.String())
			if !in.BootstrapThrough.Equal(domain.NewDate(2025, 3, 1)) {
				t.Errorf("bootstrap goal = %s, want yesterday", in.BootstrapThrough)
			}
			return domain.DayResult{Day: in.Day, Status: domain.DayProcessed}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))

	summary, err := uc.CatchUp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"2025-02-27", "2025-02-28", "2025-03-01"}
	if fmt.Sprint(days) != fmt.Sprint(want) {
		t.Fatalf("days = %v, want %v", days, want)
	}
	if summary.Processed != 3 || summary.Busy {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestCatchUpStartsAtHistoryFromWhenUninitialized(t *testing.T) {
	var first domain.Date
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) { return domain.State{}, nil },
		ProcessDayFunc: func(_ context.Context, in DayInput) (domain.DayResult, error) {
			if first.IsZero() {
				first = in.Day
			}
			return domain.DayResult{Status: domain.DayProcessed}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 1, 3, 12, 0, 0, 0, almaty))
	if _, err := uc.CatchUp(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !first.Equal(domain.YearStart(2025)) {
		t.Fatalf("first day = %s, want 2025-01-01", first)
	}
	if got := len(repo.ProcessDayCalls()); got != 2 {
		t.Fatalf("processed %d days, want 2", got)
	}
}

func TestCatchUpRetriesTransientErrors(t *testing.T) {
	calls := 0
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 28)), nil
		},
		ProcessDayFunc: func(_ context.Context, in DayInput) (domain.DayResult, error) {
			calls++
			if calls < 3 {
				return domain.DayResult{}, fmt.Errorf("commit: %w", ErrTransient)
			}
			// The commit of an earlier attempt may have succeeded.
			return domain.DayResult{Day: in.Day, Status: domain.DayAlreadyProcessed}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))

	summary, err := uc.CatchUp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if calls != 3 || summary.AlreadyProcessed != 1 {
		t.Fatalf("calls = %d, summary = %+v", calls, summary)
	}
}

func TestCatchUpGivesUpAfterAttempts(t *testing.T) {
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 28)), nil
		},
		ProcessDayFunc: func(context.Context, DayInput) (domain.DayResult, error) {
			return domain.DayResult{}, ErrTransient
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))

	if _, err := uc.CatchUp(context.Background()); !errors.Is(err, ErrTransient) {
		t.Fatalf("err = %v, want ErrTransient", err)
	}
	if got := len(repo.ProcessDayCalls()); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}

func TestCatchUpStopsOnQualityErrorWithoutRetry(t *testing.T) {
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 26)), nil
		},
		ProcessDayFunc: func(context.Context, DayInput) (domain.DayResult, error) {
			return domain.DayResult{}, &QualityError{Stats: domain.StageStats{InvalidAmountRows: 1}}
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))

	_, err := uc.CatchUp(context.Background())
	var quality *QualityError
	if !errors.As(err, &quality) {
		t.Fatalf("err = %v, want QualityError", err)
	}
	if got := len(repo.ProcessDayCalls()); got != 1 {
		t.Fatalf("calls = %d, want 1: later days must not run", got)
	}
}

func TestCatchUpStopsQuietlyWhenBusy(t *testing.T) {
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 26)), nil
		},
		ProcessDayFunc: func(context.Context, DayInput) (domain.DayResult, error) {
			return domain.DayResult{Status: domain.DayBusy}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))

	summary, err := uc.CatchUp(context.Background())
	if err != nil || !summary.Busy {
		t.Fatalf("summary = %+v, err = %v", summary, err)
	}
	if got := len(repo.ProcessDayCalls()); got != 1 {
		t.Fatalf("calls = %d, want 1", got)
	}
}

func TestCatchUpRejectsChangedHistoryFrom(t *testing.T) {
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			s := processedState(domain.NewDate(2025, 2, 26))
			s.HistoryFrom = domain.YearStart(2024)
			return s, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))
	if _, err := uc.CatchUp(context.Background()); !errors.Is(err, ErrHistoryFromChanged) {
		t.Fatalf("err = %v, want ErrHistoryFromChanged", err)
	}
}

func TestCatchUpStopsBetweenDaysOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	repo := &aggregationRepoMock{
		StateFunc: func(context.Context) (domain.State, error) {
			return processedState(domain.NewDate(2025, 2, 20)), nil
		},
		ProcessDayFunc: func(context.Context, DayInput) (domain.DayResult, error) {
			cancel() // stop signal while the first day runs; that day still finishes
			return domain.DayResult{Status: domain.DayProcessed}, nil
		},
	}
	uc := newTestUseCase(repo, time.Date(2025, 3, 2, 12, 0, 0, 0, almaty))

	summary, err := uc.CatchUp(ctx)
	if !errors.Is(err, context.Canceled) || summary.Processed != 1 {
		t.Fatalf("summary = %+v, err = %v", summary, err)
	}
}
