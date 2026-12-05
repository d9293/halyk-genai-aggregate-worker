package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
)

// AggregationRepo prepares the yearly payer/recipient sums from the source view
// dm.v_bs_transaction_info: tables aggregation_transfer,
// aggregation_processed_day and aggregation_state (docs/backend-tech-spec.md, 8 and 11).
//
// Every operation is one transaction under the worker advisory lock. Source
// rows never leave PostgreSQL: grouping, sums and checks run in SQL.
type AggregationRepo struct {
	pool *pgxpool.Pool
}

func NewAggregationRepo(pool *pgxpool.Pool) *AggregationRepo {
	return &AggregationRepo{pool: pool}
}

func (r *AggregationRepo) State(ctx context.Context) (domain.State, error) {
	s, err := scanState(r.pool.QueryRow(ctx, selectState))
	if err != nil {
		return domain.State{}, workerError("read state", err)
	}
	return s, nil
}

// ProcessDay publishes one day: its contribution is added to the yearly sums,
// the day is written to the journal and processed_through moves to it, all in
// one commit. A day already in the journal is not added again.
func (r *AggregationRepo) ProcessDay(ctx context.Context, in aggregation.DayInput) (domain.DayResult, error) {
	res := domain.DayResult{Day: in.Day}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return res, workerError("begin transaction", err)
	}
	// After Commit this is a no-op. The temp stage table goes with it.
	defer func() { _ = tx.Rollback(ctx) }()

	locked, err := tryWorkerLock(ctx, tx)
	if err != nil {
		return res, err
	}
	if !locked {
		res.Status = domain.DayBusy
		return res, nil
	}
	if err := setLocalTimeouts(ctx, tx, in.Timeouts); err != nil {
		return res, err
	}

	state, err := lockState(ctx, tx)
	if err != nil {
		return res, err
	}
	if !state.Initialized() {
		if state, err = initState(ctx, tx, in.HistoryFrom, in.BootstrapThrough); err != nil {
			return res, err
		}
	} else if !state.HistoryFrom.Equal(in.HistoryFrom) {
		return res, fmt.Errorf("%w: stored %s, configured %s", aggregation.ErrHistoryFromChanged, state.HistoryFrom, in.HistoryFrom)
	}

	var logged bool
	err = tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM public.aggregation_processed_day WHERE operation_date = $1::date)`,
		in.Day.String()).Scan(&logged)
	if err != nil {
		return res, workerError("read day journal", err)
	}
	covered := state.Covers(in.Day)
	switch {
	case logged && covered:
		res.Status = domain.DayAlreadyProcessed
		res.DataVersion = state.DataVersion
		return res, nil
	case logged != covered:
		return res, fmt.Errorf("%w: day %s in journal=%t, processed_through=%s",
			aggregation.ErrIntegrity, in.Day, logged, state.ProcessedThrough)
	}
	if next := state.NextDay(); !in.Day.Equal(next) {
		return res, fmt.Errorf("%w: got %s, the next day is %s", aggregation.ErrContinuity, in.Day, next)
	}

	stats, err := prepareStage(ctx, tx, in.Day, in.Day.AddDays(1))
	if err != nil {
		return res, err
	}

	if _, err := tx.Exec(ctx, sqlApplyStage); err != nil {
		return res, workerError("apply stage", err)
	}
	newVersion := state.DataVersion + 1
	if _, err := tx.Exec(ctx, sqlMarkDay, in.Day.String(), newVersion); err != nil {
		return res, workerError("mark day", err)
	}
	var (
		advancedVersion int64
		ignored         any
	)
	err = tx.QueryRow(ctx, sqlAdvanceState, in.Day.String(), state.DataVersion).Scan(&advancedVersion, &ignored, &ignored)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && advancedVersion != newVersion) {
		return res, fmt.Errorf("%w: state did not advance to %s with version %d", aggregation.ErrIntegrity, in.Day, newVersion)
	}
	if err != nil {
		return res, workerError("advance state", err)
	}

	if err := tx.Commit(ctx); err != nil {
		// The outcome may be unknown; a retry finds the day in the journal if it committed.
		return res, workerError("commit", err)
	}
	res.Status = domain.DayProcessed
	res.Stats = stats
	res.DataVersion = newVersion
	return res, nil
}

// EmptyDays lists the journaled days from `from` on that had no source rows.
func (r *AggregationRepo) EmptyDays(ctx context.Context, from domain.Date) ([]domain.Date, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT operation_date::text FROM public.aggregation_processed_day
		WHERE source_row_count = 0 AND operation_date >= $1::date
		ORDER BY operation_date`, from.String())
	if err != nil {
		return nil, workerError("read empty days", err)
	}
	defer rows.Close()
	var days []domain.Date
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, workerError("read empty days", err)
		}
		d, err := domain.ParseDate(s)
		if err != nil {
			return nil, fmt.Errorf("read empty days: %w", err)
		}
		days = append(days, d)
	}
	if err := rows.Err(); err != nil {
		return nil, workerError("read empty days", err)
	}
	return days, nil
}

// RefillDay adds the source rows of a day that was processed empty and has
// data now. Safe: an empty day added nothing to the yearly sums, so its rows
// are added once and the journal row stops being empty. processed_through
// does not move; data_version grows by one. A day that is still empty
// returns DayStillEmpty; one that is no longer empty in the journal (refilled
// by another worker) returns DayAlreadyProcessed.
func (r *AggregationRepo) RefillDay(ctx context.Context, in aggregation.DayInput) (domain.DayResult, error) {
	res := domain.DayResult{Day: in.Day}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return res, workerError("begin transaction", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	locked, err := tryWorkerLock(ctx, tx)
	if err != nil {
		return res, err
	}
	if !locked {
		res.Status = domain.DayBusy
		return res, nil
	}
	if err := setLocalTimeouts(ctx, tx, in.Timeouts); err != nil {
		return res, err
	}
	state, err := lockState(ctx, tx)
	if err != nil {
		return res, err
	}

	var journaledRows int64
	err = tx.QueryRow(ctx,
		`SELECT source_row_count FROM public.aggregation_processed_day WHERE operation_date = $1::date FOR UPDATE`,
		in.Day.String()).Scan(&journaledRows)
	if errors.Is(err, pgx.ErrNoRows) {
		return res, fmt.Errorf("%w: day %s to refill is not in the journal", aggregation.ErrIntegrity, in.Day)
	}
	if err != nil {
		return res, workerError("read day journal", err)
	}
	if journaledRows > 0 {
		res.Status = domain.DayAlreadyProcessed
		res.DataVersion = state.DataVersion
		return res, nil
	}

	stats, err := prepareStage(ctx, tx, in.Day, in.Day.AddDays(1))
	if err != nil {
		return res, err
	}
	if stats.SourceRows == 0 {
		res.Status = domain.DayStillEmpty
		res.DataVersion = state.DataVersion
		return res, nil
	}

	if _, err := tx.Exec(ctx, sqlApplyStage); err != nil {
		return res, workerError("apply stage", err)
	}
	newVersion := state.DataVersion + 1
	if _, err := tx.Exec(ctx, sqlRefillDay, in.Day.String(), newVersion); err != nil {
		return res, workerError("rewrite day journal", err)
	}
	var bumped int64
	err = tx.QueryRow(ctx, sqlRebuildBumpVersion, state.DataVersion).Scan(&bumped)
	if errors.Is(err, pgx.ErrNoRows) {
		return res, fmt.Errorf("%w: data version changed during refill", aggregation.ErrIntegrity)
	}
	if err != nil {
		return res, workerError("bump data version", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return res, workerError("commit", err)
	}
	res.Status = domain.DayProcessed
	res.Stats = stats
	res.DataVersion = bumped
	return res, nil
}

// RebuildYear recomputes the processed part of one year from the source and
// replaces it: yearly rows (vanished keys disappear), the journal of every day
// of the range, and one new data version. processed_through is unchanged.
func (r *AggregationRepo) RebuildYear(ctx context.Context, in aggregation.RebuildInput) (domain.RebuildResult, error) {
	res := domain.RebuildResult{Year: in.Year}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return res, workerError("begin transaction", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	locked, err := tryWorkerLock(ctx, tx)
	if err != nil {
		return res, err
	}
	if !locked {
		return res, aggregation.ErrBusy
	}
	if err := setLocalTimeouts(ctx, tx, in.Timeouts); err != nil {
		return res, err
	}

	state, err := lockState(ctx, tx)
	if err != nil {
		return res, err
	}
	if !state.BootstrapComplete {
		return res, aggregation.ErrNotBootstrapped
	}
	from := domain.YearStart(in.Year)
	if in.Year < state.HistoryFrom.Year() || from.After(state.ProcessedThrough) {
		return res, fmt.Errorf("%w: year %d, processed %s..%s",
			aggregation.ErrYearNotCovered, in.Year, state.HistoryFrom, state.ProcessedThrough)
	}
	// Exclusive end: the next January 1 or the first unprocessed day.
	end := domain.YearStart(in.Year + 1)
	if afterProcessed := state.ProcessedThrough.AddDays(1); afterProcessed.Before(end) {
		end = afterProcessed
	}

	stats, err := prepareStage(ctx, tx, from, end)
	if err != nil {
		return res, err
	}

	if _, err := tx.Exec(ctx, sqlRebuildDeleteYear, in.Year); err != nil {
		return res, workerError("delete year", err)
	}
	if _, err := tx.Exec(ctx, sqlRebuildInsertYear); err != nil {
		return res, workerError("insert year", err)
	}
	newVersion := state.DataVersion + 1
	tag, err := tx.Exec(ctx, sqlRebuildMarkDays, from.String(), end.String(), newVersion)
	if err != nil {
		return res, workerError("rewrite day journal", err)
	}
	if days := from.DaysUntil(end); tag.RowsAffected() != int64(days) {
		return res, fmt.Errorf("%w: journal has %d of %d days of %s..%s",
			aggregation.ErrIntegrity, tag.RowsAffected(), days, from, end.AddDays(-1))
	}
	var bumped int64
	err = tx.QueryRow(ctx, sqlRebuildBumpVersion, state.DataVersion).Scan(&bumped)
	if errors.Is(err, pgx.ErrNoRows) {
		return res, fmt.Errorf("%w: data version changed during rebuild", aggregation.ErrIntegrity)
	}
	if err != nil {
		return res, workerError("bump data version", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return res, workerError("commit", err)
	}
	res.From = from
	res.Through = end.AddDays(-1)
	res.Stats = stats
	res.DataVersion = bumped
	return res, nil
}

// tryWorkerLock takes the worker advisory lock for this transaction, without
// waiting. false means another aggregation holds it.
func tryWorkerLock(ctx context.Context, tx pgx.Tx) (bool, error) {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1, $2)`, workerLockClass, workerLockObject).Scan(&locked); err != nil {
		return false, workerError("take worker lock", err)
	}
	return locked, nil
}

// setLocalTimeouts applies to this transaction only (set_config is_local = true).
func setLocalTimeouts(ctx context.Context, tx pgx.Tx, t aggregation.Timeouts) error {
	_, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)`,
		timeoutSetting(t.Lock), timeoutSetting(t.Statement))
	if err != nil {
		return workerError("set timeouts", err)
	}
	return nil
}

func lockState(ctx context.Context, tx pgx.Tx) (domain.State, error) {
	s, err := scanState(tx.QueryRow(ctx, selectState+` FOR UPDATE`))
	if err != nil {
		return domain.State{}, workerError("lock state", err)
	}
	return s, nil
}

// initState fixes the history start and the bootstrap goal on the first run.
func initState(ctx context.Context, tx pgx.Tx, historyFrom, bootstrapThrough domain.Date) (domain.State, error) {
	s, err := scanState(tx.QueryRow(ctx, `
		UPDATE public.aggregation_state
		SET history_from = $1::date, bootstrap_through = $2::date, updated_at = clock_timestamp()
		WHERE id = 1 AND history_from IS NULL
		RETURNING history_from, bootstrap_through, processed_through, bootstrap_complete, data_version`,
		historyFrom.String(), bootstrapThrough.String()))
	if err != nil {
		return domain.State{}, workerError("initialize state", err)
	}
	return s, nil
}

// prepareStage builds the temp table aggregation_stage for [from, end) and
// checks it. A failed quality check returns *aggregation.QualityError before anything
// is written.
func prepareStage(ctx context.Context, tx pgx.Tx, from, end domain.Date) (domain.StageStats, error) {
	if _, err := tx.Exec(ctx, sqlPrepareStage, from.String(), end.String()); err != nil {
		return domain.StageStats{}, workerError("prepare stage", err)
	}
	var s domain.StageStats
	err := tx.QueryRow(ctx, sqlValidateStage).Scan(
		&s.SourceRows, &s.AggregateRows, &s.AmountDtTotal, &s.AmountKtTotal, &s.InvalidAmountRows)
	if err != nil {
		return domain.StageStats{}, workerError("validate stage", err)
	}
	if s.Invalid() {
		return s, &aggregation.QualityError{From: from, Through: end.AddDays(-1), Stats: s}
	}
	return s, nil
}
