package aggregation

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
)

// queue is an in-memory aggregation_command for the use case tests.
type queue struct {
	open     []domain.Command
	outcomes map[string]string // id -> done | failed | pending
	reasons  map[string]string
}

func newQueue(cmds ...domain.Command) *queue {
	return &queue{open: cmds, outcomes: map[string]string{}, reasons: map[string]string{}}
}

func (q *queue) repo(rebuild func(context.Context, RebuildInput) (domain.RebuildResult, error)) *aggregationRepoMock {
	return &aggregationRepoMock{
		ClaimCommandFunc: func(context.Context, time.Duration) (domain.Command, bool, error) {
			if len(q.open) == 0 {
				return domain.Command{}, false, nil
			}
			c := q.open[0]
			q.open = q.open[1:]
			return c, true, nil
		},
		RebuildYearFunc: rebuild,
		CompleteCommandFunc: func(_ context.Context, id string, _ domain.RebuildResult) error {
			q.outcomes[id] = "done"
			return nil
		},
		FailCommandFunc: func(_ context.Context, id, reason string) error {
			q.outcomes[id], q.reasons[id] = "failed", reason
			return nil
		},
		ReleaseCommandFunc: func(_ context.Context, id, reason string) error {
			q.outcomes[id], q.reasons[id] = "pending", reason
			return nil
		},
	}
}

func rebuildCmd(id string, year, attempts int) domain.Command {
	return domain.Command{ID: id, Action: domain.ActionRebuildYear, Year: year, RequestedBy: "api", Attempts: attempts}
}

func TestRunCommandsRunsQueueInOrder(t *testing.T) {
	q := newQueue(rebuildCmd("a", 2024, 1), rebuildCmd("b", 2025, 1))
	var years []int
	repo := q.repo(func(_ context.Context, in RebuildInput) (domain.RebuildResult, error) {
		years = append(years, in.Year)
		if in.Timeouts.Statement != time.Minute {
			t.Errorf("rebuild statement timeout = %s, want RebuildTimeout", in.Timeouts.Statement)
		}
		return domain.RebuildResult{Year: in.Year, DataVersion: 11}, nil
	})
	uc := newTestUseCase(repo, time.Now())

	s, err := uc.RunCommands(context.Background())
	if err != nil || s.Done != 2 || len(years) != 2 || years[0] != 2024 {
		t.Fatalf("summary = %+v, years = %v, err = %v", s, years, err)
	}
	if q.outcomes["a"] != "done" || q.outcomes["b"] != "done" {
		t.Fatalf("outcomes = %v", q.outcomes)
	}
	if got := repo.ClaimCommandCalls()[0].StaleAfter; got != time.Minute+staleMargin {
		t.Fatalf("stale after = %s, want RebuildTimeout + margin", got)
	}
}

func TestRunCommandsOutcomes(t *testing.T) {
	tests := []struct {
		name     string
		attempts int
		err      error
		want     string
	}{
		{"year not processed yet", 1, ErrYearNotCovered, "failed"},
		{"history not ready", 1, ErrNotBootstrapped, "failed"},
		{"bad source data", 1, &QualityError{}, "failed"},
		{"catch-up holds the lock", 1, ErrBusy, "pending"},
		{"temporary database error", 1, ErrTransient, "pending"},
		{"temporary error, attempts used up", 3, ErrTransient, "failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := newQueue(rebuildCmd("x", 2025, tt.attempts), rebuildCmd("next", 2024, 1))
			uc := newTestUseCase(q.repo(func(context.Context, RebuildInput) (domain.RebuildResult, error) {
				return domain.RebuildResult{}, tt.err
			}), time.Now())
			s, err := uc.RunCommands(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if q.outcomes["x"] != tt.want || q.reasons["x"] == "" {
				t.Fatalf("outcome = %q (%q), want %q", q.outcomes["x"], q.reasons["x"], tt.want)
			}
			// A released command ends the call; the rest wait for the next poll.
			if tt.want == "pending" && (s.Released != 1 || q.outcomes["next"] != "") {
				t.Fatalf("after release: summary = %+v, outcomes = %v", s, q.outcomes)
			}
		})
	}
}

func TestRunCommandsUnknownActionFails(t *testing.T) {
	q := newQueue(domain.Command{ID: "x", Action: "drop_everything", Year: 2025})
	uc := newTestUseCase(q.repo(func(context.Context, RebuildInput) (domain.RebuildResult, error) {
		t.Fatal("rebuild ran for an unknown action")
		return domain.RebuildResult{}, nil
	}), time.Now())
	if s, err := uc.RunCommands(context.Background()); err != nil || s.Failed != 1 || q.outcomes["x"] != "failed" {
		t.Fatalf("summary = %+v, outcomes = %v, err = %v", s, q.outcomes, err)
	}
}

func TestRunCommandsReleasesOnStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	q := newQueue(rebuildCmd("x", 2025, 1))
	repo := q.repo(func(context.Context, RebuildInput) (domain.RebuildResult, error) {
		cancel() // SIGTERM while the rebuild runs
		return domain.RebuildResult{}, context.Canceled
	})
	var recordCtxErr error
	repo.ReleaseCommandFunc = func(ctx context.Context, id, reason string) error {
		recordCtxErr = ctx.Err()
		q.outcomes[id] = "pending"
		return nil
	}
	uc := newTestUseCase(repo, time.Now())
	_, _ = uc.RunCommands(ctx)
	if q.outcomes["x"] != "pending" || recordCtxErr != nil {
		t.Fatalf("outcome = %q, record ctx err = %v; want the command handed back despite the stop", q.outcomes["x"], recordCtxErr)
	}
}

func TestRunCommandsStopsWhenOutcomeCannotBeRecorded(t *testing.T) {
	q := newQueue(rebuildCmd("x", 2025, 1), rebuildCmd("y", 2024, 1))
	repo := q.repo(func(context.Context, RebuildInput) (domain.RebuildResult, error) { return domain.RebuildResult{}, nil })
	repo.CompleteCommandFunc = func(context.Context, string, domain.RebuildResult) error { return ErrCommandLost }
	uc := newTestUseCase(repo, time.Now())
	if _, err := uc.RunCommands(context.Background()); !errors.Is(err, ErrCommandLost) {
		t.Fatalf("err = %v, want ErrCommandLost", err)
	}
	if len(repo.RebuildYearCalls()) != 1 {
		t.Fatal("kept going after an outcome could not be recorded")
	}
}
