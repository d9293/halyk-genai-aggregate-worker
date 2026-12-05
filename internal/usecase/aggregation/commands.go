package aggregation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
)

// staleMargin: a command running this long past RebuildTimeout belongs to a
// worker that died; its rebuild transaction rolled back, so it runs again.
const staleMargin = 5 * time.Minute

// recordTimeout bounds writing a command's outcome, also while stopping.
const recordTimeout = 5 * time.Second

// CommandSummary describes one RunCommands call.
type CommandSummary struct {
	Done   int
	Failed int
	// Released: a command went back to the queue (another aggregation was
	// running, a temporary database error, or the worker is stopping).
	Released int
}

// RunCommands executes open aggregation_command rows, oldest first, until the
// queue is empty. A command that has to wait goes back to the queue and ends
// this call; the next poll tries again.
func (u *UseCase) RunCommands(ctx context.Context) (CommandSummary, error) {
	var s CommandSummary
	for {
		if err := ctx.Err(); err != nil {
			return s, err
		}
		cmd, ok, err := u.repo.ClaimCommand(ctx, u.cfg.RebuildTimeout+staleMargin)
		if err != nil {
			return s, fmt.Errorf("claim command: %w", err)
		}
		if !ok {
			return s, nil
		}
		status, err := u.runCommand(ctx, cmd)
		if err != nil {
			return s, err
		}
		switch status {
		case "done":
			s.Done++
		case "failed":
			s.Failed++
		case "pending":
			s.Released++
			return s, nil
		}
	}
}

// runCommand executes one claimed command and records its outcome. The
// returned error is about recording only; the command's own failure is
// stored in the table.
func (u *UseCase) runCommand(ctx context.Context, cmd domain.Command) (string, error) {
	log := slog.With("commandId", cmd.ID, "action", cmd.Action, "year", cmd.Year,
		"requestedBy", cmd.RequestedBy, "attempt", cmd.Attempts)
	log.InfoContext(ctx, "command started")

	if cmd.Action != domain.ActionRebuildYear {
		return u.record(ctx, log, cmd, "failed", fmt.Sprintf("unknown action %q", cmd.Action), domain.RebuildResult{})
	}

	res, err := u.RebuildYear(ctx, cmd.Year)
	switch {
	case err == nil:
		return u.record(ctx, log, cmd, "done", "", res)
	case ctx.Err() != nil:
		return u.record(ctx, log, cmd, "pending", "worker stopped before the rebuild finished", res)
	case errors.Is(err, ErrBusy):
		return u.record(ctx, log, cmd, "pending", err.Error(), res)
	case errors.Is(err, ErrTransient) && cmd.Attempts < u.cfg.Attempts:
		return u.record(ctx, log, cmd, "pending", err.Error(), res)
	default:
		return u.record(ctx, log, cmd, "failed", err.Error(), res)
	}
}

func (u *UseCase) record(ctx context.Context, log *slog.Logger, cmd domain.Command, status, reason string, res domain.RebuildResult) (string, error) {
	// Written even when ctx is cancelled, so a stopping worker hands the
	// command back at once instead of leaving it to the stale timeout.
	recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()

	var err error
	switch status {
	case "done":
		err = u.repo.CompleteCommand(recordCtx, cmd.ID, res)
	case "failed":
		err = u.repo.FailCommand(recordCtx, cmd.ID, reason)
	default:
		err = u.repo.ReleaseCommand(recordCtx, cmd.ID, reason)
	}
	if err != nil {
		log.ErrorContext(ctx, "command outcome not recorded", "status", status, "error", err)
		return status, fmt.Errorf("record command %s: %w", cmd.ID, err)
	}
	if status == "failed" {
		log.ErrorContext(ctx, "command failed", "reason", reason)
	} else {
		log.InfoContext(ctx, "command finished", "status", status, "reason", reason)
	}
	return status, nil
}
