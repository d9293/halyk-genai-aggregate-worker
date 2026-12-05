package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
)

// ClaimCommand marks the oldest open aggregation_command as running and
// returns it; ok is false when the queue is empty. A command running longer
// than staleAfter is claimed again (its worker died).
func (r *AggregationRepo) ClaimCommand(ctx context.Context, staleAfter time.Duration) (domain.Command, bool, error) {
	var c domain.Command
	var action string
	err := r.pool.QueryRow(ctx, sqlClaimCommand, staleAfter.Seconds()).
		Scan(&c.ID, &action, &c.Year, &c.RequestedBy, &c.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Command{}, false, nil
	}
	if err != nil {
		return domain.Command{}, false, workerError("claim command", err)
	}
	c.Action = domain.CommandAction(action)
	return c, true, nil
}

// rebuildResult is aggregation_command.result for a finished rebuild_year.
type rebuildResult struct {
	From          string `json:"from"`
	Through       string `json:"through"`
	SourceRows    int64  `json:"sourceRows"`
	AggregateRows int64  `json:"aggregateRows"`
	AmountDtTotal string `json:"amountDtTotal"`
	AmountKtTotal string `json:"amountKtTotal"`
	DataVersion   int64  `json:"dataVersion,string"`
}

func (r *AggregationRepo) CompleteCommand(ctx context.Context, id string, res domain.RebuildResult) error {
	payload, err := json.Marshal(rebuildResult{
		From: res.From.String(), Through: res.Through.String(),
		SourceRows: res.Stats.SourceRows, AggregateRows: res.Stats.AggregateRows,
		AmountDtTotal: res.Stats.AmountDtTotal, AmountKtTotal: res.Stats.AmountKtTotal,
		DataVersion: res.DataVersion,
	})
	if err != nil {
		return fmt.Errorf("encode command result: %w", err)
	}
	return r.finishCommand(ctx, id, "done", string(payload), nil)
}

func (r *AggregationRepo) FailCommand(ctx context.Context, id, reason string) error {
	return r.finishCommand(ctx, id, "failed", nil, &reason)
}

// ReleaseCommand puts a claimed command back in the queue; reason is kept in
// the error column for people looking at the table.
func (r *AggregationRepo) ReleaseCommand(ctx context.Context, id, reason string) error {
	return r.finishCommand(ctx, id, "pending", nil, &reason)
}

func (r *AggregationRepo) finishCommand(ctx context.Context, id, status string, result any, reason *string) error {
	tag, err := r.pool.Exec(ctx, sqlFinishCommand, id, status, result, reason)
	if err != nil {
		return workerError("finish command", err)
	}
	if tag.RowsAffected() != 1 {
		// Another worker reclaimed it as stale; its outcome wins.
		return fmt.Errorf("%w: command %s is no longer running here", aggregation.ErrCommandLost, id)
	}
	return nil
}
