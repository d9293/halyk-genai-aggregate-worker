package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
)

// run starts loop with fast timings and stops it after d.
func runLoop(t *testing.T, s schedule, d time.Duration, catchUp, commands func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	if err := loop(ctx, s, catchUp, commands); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("loop returned %v, want it to run until ctx ends", err)
	}
}

func TestLoopCatchUpOnScheduleCommandsEveryPoll(t *testing.T) {
	var catchUps, polls atomic.Int32
	runLoop(t, schedule{interval: 100 * time.Millisecond, errorInterval: time.Hour, poll: 10 * time.Millisecond}, 250*time.Millisecond,
		func(context.Context) error { catchUps.Add(1); return nil },
		func(context.Context) error { polls.Add(1); return nil })

	// At 0, 100 and 200 ms.
	if n := catchUps.Load(); n != 3 {
		t.Errorf("catch-ups = %d, want 3 (start, then every interval)", n)
	}
	if n := polls.Load(); n < 10 {
		t.Errorf("command polls = %d, want the queue checked about every 10ms", n)
	}
}

func TestLoopUsesErrorIntervalAfterFailedCatchUp(t *testing.T) {
	var catchUps atomic.Int32
	runLoop(t, schedule{interval: time.Hour, errorInterval: 20 * time.Millisecond, poll: 5 * time.Millisecond}, 110*time.Millisecond,
		func(context.Context) error { catchUps.Add(1); return errors.New("database is down") },
		func(context.Context) error { return nil })
	if n := catchUps.Load(); n < 3 {
		t.Errorf("catch-ups = %d, want retries every errorInterval, not one per hour", n)
	}
}

func TestLoopKeepsGoingWhenCommandsFail(t *testing.T) {
	var polls atomic.Int32
	runLoop(t, schedule{interval: time.Hour, errorInterval: time.Hour, poll: 5 * time.Millisecond}, 60*time.Millisecond,
		func(context.Context) error { return nil },
		func(context.Context) error { polls.Add(1); return errors.New("claim failed") })
	if n := polls.Load(); n < 3 {
		t.Errorf("polls = %d, want the loop to survive command errors", n)
	}
}

func TestLoopStopsDuringPause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- loop(ctx, schedule{interval: time.Hour, errorInterval: time.Hour, poll: time.Hour},
			func(context.Context) error { return nil }, func(context.Context) error { return nil })
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("loop did not stop on cancel")
	}
}

func TestWorkerHealthReportsLastCatchUp(t *testing.T) {
	h := &workerHealth{started: time.Now()}
	get := func(path string) (int, map[string]any) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		var body map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		return rec.Code, body
	}

	if code, body := get("/health"); code != http.StatusOK || body["lastCatchUpAt"] != nil {
		t.Fatalf("before first run: %d %v", code, body)
	}
	h.recordCatchUp(aggregation.RunSummary{}, errors.New("day 2026-12-03: bad source data"))
	if code, body := get("/health"); code != http.StatusOK || body["lastCatchUpOk"] != false || body["lastCatchUpError"] == nil {
		t.Fatalf("after failed run (still 200): %d %v", code, body)
	}

	// A recent day Data Engineering did not load.
	h.recordCatchUp(aggregation.RunSummary{
		ProcessedThrough: domain.NewDate(2026, 12, 4),
		EmptyDays:        []domain.Date{domain.NewDate(2026, 12, 2)},
	}, nil)
	code, body := get("/health")
	if code != http.StatusOK || body["lastCatchUpOk"] != true || body["lastCatchUpError"] != nil ||
		body["processedThrough"] != "2026-12-04" || fmt.Sprint(body["emptyDays"]) != "[2026-12-02]" {
		t.Fatalf("run with an empty day: %d %v", code, body)
	}
	if code, _ := get("/other"); code != http.StatusNotFound {
		t.Fatalf("unknown path = %d", code)
	}
}
