package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
)

// scanState reads the selectState columns.
func scanState(row pgx.Row) (domain.State, error) {
	var (
		historyFrom, bootstrapThrough, processedThrough *time.Time
		s                                               domain.State
	)
	if err := row.Scan(&historyFrom, &bootstrapThrough, &processedThrough, &s.BootstrapComplete, &s.DataVersion); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.State{}, fmt.Errorf("%w: aggregation_state has no row id = 1", aggregation.ErrIntegrity)
		}
		return domain.State{}, err
	}
	s.HistoryFrom = optionalDate(historyFrom)
	s.BootstrapThrough = optionalDate(bootstrapThrough)
	s.ProcessedThrough = optionalDate(processedThrough)
	return s, nil
}

func optionalDate(t *time.Time) domain.Date {
	if t == nil {
		return domain.Date{}
	}
	return domain.DateFromDB(*t)
}

// isTransient reports whether a worker transaction that failed with err is
// worth running again from the start.
func isTransient(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", // serialization_failure
			"40P01", // deadlock_detected
			"55P03", // lock_not_available (lock_timeout)
			"57P01", // admin_shutdown
			"57P02", // crash_shutdown
			"57P03": // cannot_connect_now
			return true
		}
		// Class 08: connection exceptions.
		return len(pgErr.Code) == 5 && pgErr.Code[:2] == "08"
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var connectErr *pgconn.ConnectError
	var netErr net.Error
	return errors.As(err, &connectErr) || errors.As(err, &netErr) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// workerError wraps a database error of a worker transaction, marking the
// ones worth retrying with aggregation.ErrTransient.
func workerError(op string, err error) error {
	if isTransient(err) {
		return fmt.Errorf("%s: %w: %w", op, aggregation.ErrTransient, err)
	}
	return fmt.Errorf("%s: %w", op, err)
}
