package app

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
)

type schedule struct {
	// interval: pause after a finished catch-up; errorInterval: after a failed one.
	interval, errorInterval time.Duration
	// poll: how often the command queue is checked between catch-ups.
	poll time.Duration
}

// loop runs catchUp at start and then on its schedule, and checks the command
// queue at start and every poll. Both run in this one goroutine, so they never
// compete for the worker lock inside one process. A failed job is logged by
// the job and tried again later; it never stops the loop, because a restart
// would not fix the database or the data. loop returns when ctx ends.
func loop(ctx context.Context, s schedule, catchUp, commands func(context.Context) error) error {
	nextCatchUp := time.Now()
	for {
		if !time.Now().Before(nextCatchUp) {
			wait := s.interval
			if err := catchUp(ctx); err != nil {
				wait = s.errorInterval
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			nextCatchUp = time.Now().Add(wait)
		}

		_ = commands(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		wait := min(s.poll, time.Until(nextCatchUp))
		timer := time.NewTimer(max(wait, 0))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// workerHealth answers the liveness probe and shows the last catch-up, for
// people looking at a pod. It is always 200 while the process runs: a failed
// run or missing source data is an alert in the logs, not a reason to restart.
type workerHealth struct {
	started time.Time

	mu      sync.Mutex
	last    *catchUpReport
	lastErr string
}

type catchUpReport struct {
	at      time.Time
	summary aggregation.RunSummary
}

func (h *workerHealth) recordCatchUp(s aggregation.RunSummary, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last = &catchUpReport{at: time.Now(), summary: s}
	h.lastErr = ""
	if err != nil {
		h.lastErr = err.Error()
	}
}

func (h *workerHealth) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/health" {
		http.NotFound(w, r)
		return
	}
	h.mu.Lock()
	body := map[string]any{"status": "ok", "startedAt": h.started.Format(time.RFC3339)}
	if c := h.last; c != nil {
		body["lastCatchUpAt"] = c.at.Format(time.RFC3339)
		body["lastCatchUpOk"] = h.lastErr == ""
		if h.lastErr != "" {
			body["lastCatchUpError"] = h.lastErr
		}
		if !c.summary.ProcessedThrough.IsZero() {
			body["processedThrough"] = c.summary.ProcessedThrough.String()
		}
		empty := make([]string, 0, len(c.summary.EmptyDays))
		for _, d := range c.summary.EmptyDays {
			empty = append(empty, d.String())
		}
		body["emptyDays"] = empty
	}
	h.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}
