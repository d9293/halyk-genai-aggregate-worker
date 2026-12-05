package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/d9293/halyk-genai-aggregate-worker/internal/domain"
	"github.com/d9293/halyk-genai-aggregate-worker/internal/usecase/aggregation"
	"github.com/d9293/halyk-genai-aggregate-worker/schema/postgresql/migration"
)

// Integration tests run against a real PostgreSQL 17 when
// INTEGRATION_POSTGRES_URL is set (make test-integration). Each test starts
// from an empty mock source and freshly migrated aggregation_* tables.

const halyk = "HSBKKZKX"

var historyFrom = domain.YearStart(2024)

func setup(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("INTEGRATION_POSTGRES_URL")
	if url == "" {
		t.Skip("INTEGRATION_POSTGRES_URL is not set; run make test-integration")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	_, err = pool.Exec(ctx, `
		DROP TABLE IF EXISTS aggregation_command, aggregation_transfer, aggregation_client, aggregation_processed_day, aggregation_state, aggregation_schema_migration;
		DROP SCHEMA IF EXISTS dm CASCADE;
		CREATE SCHEMA dm;
		CREATE TABLE dm.bs_transaction_info (
			date_value date, date_change timestamp DEFAULT CURRENT_DATE, biniin varchar(50), currency varchar(50),
			amount_dt numeric, amount_dt_nat numeric, amount_kt numeric, amount_kt_nat numeric,
			payer_biniin varchar(50), payer_name varchar(1000), payer_bank varchar(50), payer_bank_name varchar(200),
			recipient_biniin varchar(50), recipient_name varchar(1000), recipient_bank varchar(50), recipient_bank_name varchar(200),
			knp varchar(5), knp_name varchar(500), payment_purpose text, sign_internet_div numeric);
		CREATE VIEW dm.v_bs_transaction_info AS SELECT * FROM dm.bs_transaction_info;`)
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool, migration.FS); err != nil {
		t.Fatal(err)
	}
	return pool
}

// row is one source row with the fields the aggregation reads. nil means
// NULL in the source.
type row struct {
	day                                          string
	biniin, payer, payerBank, recipient, recBank *string
	dt, kt                                       *string
}

func ptr(s string) *string { return &s }

// payerSide is the row of a Halyk payer's account: biniin = payer, amount in kt.
func payerSide(day, payer, payerBank, recipient, recBank, amount string) row {
	return row{day: day, biniin: ptr(payer), payer: ptr(payer), payerBank: ptr(payerBank),
		recipient: ptr(recipient), recBank: ptr(recBank), dt: ptr("0"), kt: ptr(amount)}
}

// recipientSide is the row of a Halyk recipient's account: biniin = recipient, amount in dt.
func recipientSide(day, payer, payerBank, recipient, recBank, amount string) row {
	return row{day: day, biniin: ptr(recipient), payer: ptr(payer), payerBank: ptr(payerBank),
		recipient: ptr(recipient), recBank: ptr(recBank), dt: ptr(amount), kt: ptr("0")}
}

func insert(t *testing.T, pool *pgxpool.Pool, rows ...row) {
	t.Helper()
	for _, r := range rows {
		_, err := pool.Exec(context.Background(), `
			INSERT INTO dm.bs_transaction_info
				(date_value, biniin, payer_biniin, payer_bank, recipient_biniin, recipient_bank, amount_dt_nat, amount_kt_nat)
			VALUES ($1::date, $2, $3, $4, $5, $6, $7::numeric, $8::numeric)`,
			r.day, r.biniin, r.payer, r.payerBank, r.recipient, r.recBank, r.dt, r.kt)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func dayInput(day domain.Date, bootstrapThrough domain.Date) aggregation.DayInput {
	return aggregation.DayInput{
		Day: day, HistoryFrom: historyFrom, BootstrapThrough: bootstrapThrough,
		Timeouts: aggregation.Timeouts{Lock: 5 * time.Second, Statement: time.Minute},
	}
}

// processThrough publishes every day from historyFrom through last.
func processThrough(t *testing.T, repo *AggregationRepo, last domain.Date) domain.DayResult {
	t.Helper()
	var res domain.DayResult
	for day := historyFrom; !day.After(last); day = day.AddDays(1) {
		var err error
		res, err = repo.ProcessDay(context.Background(), dayInput(day, last))
		if err != nil || res.Status != domain.DayProcessed {
			t.Fatalf("day %s: %+v, %v", day, res, err)
		}
	}
	return res
}

type key struct {
	year                                 int
	payer, payerBank, recipient, recBank string
}

type value struct {
	dt, kt string
	rows   int64
}

func transfers(t *testing.T, pool *pgxpool.Pool) map[key]value {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT year, payer_biniin, payer_bank, recipient_biniin, recipient_bank,
		       amount_dt_nat::text, amount_kt_nat::text, source_row_count
		FROM aggregation_transfer`)
	if err != nil {
		t.Fatal(err)
	}
	got := map[key]value{}
	for rows.Next() {
		var k key
		var v value
		if err := rows.Scan(&k.year, &k.payer, &k.payerBank, &k.recipient, &k.recBank, &v.dt, &v.kt, &v.rows); err != nil {
			t.Fatal(err)
		}
		got[k] = v
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got
}

func assertTransfers(t *testing.T, pool *pgxpool.Pool, want map[key]value) {
	t.Helper()
	got := transfers(t, pool)
	if len(got) != len(want) {
		t.Errorf("got %d rows, want %d: %v", len(got), len(want), got)
	}
	for k, w := range want {
		if g, ok := got[k]; !ok || g != w {
			t.Errorf("%+v = %+v (present %t), want %+v", k, g, ok, w)
		}
	}
}

const kaspi = "CASPKZKA"

func TestProcessDayCalculation(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	insert(t, pool,
		// Kaspi client 200 pays Halyk client 100 on two days: one key, summed.
		recipientSide("2024-01-01", "200", kaspi, "100", halyk, "10"),
		recipientSide("2024-01-02", "200", kaspi, "100", halyk, "5.005"),
		// Halyk client 100 pays Kaspi client 300: another key, payer side.
		payerSide("2024-01-01", "100", halyk, "300", kaspi, "7"),
		// One payment between Halyk clients 300 and 200, seen from both
		// accounts: merged into one row that keeps both sums.
		payerSide("2024-01-01", "300", halyk, "200", halyk, "40"),
		recipientSide("2024-01-01", "300", halyk, "200", halyk, "40"),
		// Own transfer, zero and negative amounts are kept as they are.
		payerSide("2024-01-02", "100", halyk, "100", halyk, "0"),
		payerSide("2024-01-02", "100", halyk, "100", halyk, "-3"),
		// Leading zeros are kept; NULL identifiers and banks become '', NULL amounts 0.
		payerSide("2024-01-02", "000000000001", halyk, "300", kaspi, "1"),
		row{day: "2024-01-02", biniin: ptr("100"), payer: ptr("100"), payerBank: ptr(halyk), kt: ptr("2")},
		// Another year and a day after the processed range: not in 2024 sums.
		recipientSide("2025-01-01", "200", kaspi, "100", halyk, "99"),
		recipientSide("2024-01-03", "200", kaspi, "100", halyk, "1000"),
	)

	last := processThrough(t, repo, domain.NewDate(2024, 1, 2))
	// Day 2: 200 -> 100, two own transfers, 000..1 -> 300 and the NULL row.
	if last.DataVersion != 2 || last.Stats.SourceRows != 5 || last.Stats.AmountDtTotal != "5.005" || last.Stats.AmountKtTotal != "0" {
		t.Fatalf("last day = %+v", last)
	}

	assertTransfers(t, pool, map[key]value{
		{2024, "200", kaspi, "100", halyk}:          {"15.005", "0", 2},
		{2024, "100", halyk, "300", kaspi}:          {"0", "7", 1},
		{2024, "300", halyk, "200", halyk}:          {"40", "40", 2},
		{2024, "100", halyk, "100", halyk}:          {"0", "-3", 2},
		{2024, "000000000001", halyk, "300", kaspi}: {"0", "1", 1},
		{2024, "100", halyk, "", ""}:                {"0", "2", 1},
	})

	state, err := repo.State(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !state.BootstrapComplete || !state.ProcessedThrough.Equal(domain.NewDate(2024, 1, 2)) || state.DataVersion != 2 {
		t.Fatalf("state = %+v", state)
	}

	// The journal holds each day's totals.
	var rows int64
	var dt, kt string
	if err := pool.QueryRow(context.Background(), `
		SELECT source_row_count, amount_dt_total::text, amount_kt_total::text
		FROM aggregation_processed_day WHERE operation_date = '2024-01-01'`).Scan(&rows, &dt, &kt); err != nil {
		t.Fatal(err)
	}
	if rows != 4 || dt != "50" || kt != "47" {
		t.Fatalf("journal 2024-01-01: rows %d, dt %s, kt %s", rows, dt, kt)
	}
}

func TestProcessDayTwiceDoesNotDoubleCount(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	insert(t, pool, recipientSide("2024-01-01", "200", kaspi, "100", halyk, "100"))
	processThrough(t, repo, domain.NewDate(2024, 1, 1))

	res, err := repo.ProcessDay(context.Background(), dayInput(historyFrom, historyFrom))
	if err != nil || res.Status != domain.DayAlreadyProcessed || res.DataVersion != 1 {
		t.Fatalf("repeat = %+v, %v", res, err)
	}
	assertTransfers(t, pool, map[key]value{{2024, "200", kaspi, "100", halyk}: {"100", "0", 1}})
}

func TestProcessDayEmptyDayAdvances(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	processThrough(t, repo, domain.NewDate(2024, 1, 3))

	var days int
	var dt, kt string
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*), sum(amount_dt_total)::text, sum(amount_kt_total)::text
		 FROM aggregation_processed_day WHERE source_row_count = 0`).Scan(&days, &dt, &kt); err != nil {
		t.Fatal(err)
	}
	if days != 3 || dt != "0" || kt != "0" {
		t.Fatalf("empty days logged = %d, totals %s/%s", days, dt, kt)
	}
}

func TestRefillDayAddsLateDataOnce(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	ctx := context.Background()
	insert(t, pool, recipientSide("2024-01-01", "200", kaspi, "100", halyk, "10"))
	// 01-02 and 01-03 are not uploaded: processed empty.
	processThrough(t, repo, domain.NewDate(2024, 1, 3))

	empty, err := repo.EmptyDays(ctx, historyFrom)
	if err != nil || fmt.Sprint(empty) != "[2024-01-02 2024-01-03]" {
		t.Fatalf("empty days = %v, %v", empty, err)
	}

	// Still nothing for 01-03: nothing changes.
	res, err := repo.RefillDay(ctx, dayInput(domain.NewDate(2024, 1, 3), historyFrom))
	if err != nil || res.Status != domain.DayStillEmpty || res.DataVersion != 3 {
		t.Fatalf("still empty: %+v, %v", res, err)
	}

	// Data Engineering uploads 01-02 late: added to the year, journal filled,
	// new version, processed_through unchanged.
	insert(t, pool,
		recipientSide("2024-01-02", "200", kaspi, "100", halyk, "5"),
		payerSide("2024-01-02", "100", halyk, "300", kaspi, "7"))
	res, err = repo.RefillDay(ctx, dayInput(domain.NewDate(2024, 1, 2), historyFrom))
	if err != nil || res.Status != domain.DayProcessed || res.Stats.SourceRows != 2 || res.DataVersion != 4 {
		t.Fatalf("refill: %+v, %v", res, err)
	}
	assertTransfers(t, pool, map[key]value{
		{2024, "200", kaspi, "100", halyk}: {"15", "0", 2},
		{2024, "100", halyk, "300", kaspi}: {"0", "7", 1},
	})
	var rows int64
	var version int64
	if err := pool.QueryRow(ctx, `SELECT source_row_count, data_version FROM aggregation_processed_day WHERE operation_date = '2024-01-02'`).
		Scan(&rows, &version); err != nil {
		t.Fatal(err)
	}
	state, _ := repo.State(ctx)
	if rows != 2 || version != 4 || state.DataVersion != 4 || !state.ProcessedThrough.Equal(domain.NewDate(2024, 1, 3)) {
		t.Fatalf("journal rows %d v%d, state %+v", rows, version, state)
	}

	// A second refill of the same day adds nothing: it is no longer empty.
	res, err = repo.RefillDay(ctx, dayInput(domain.NewDate(2024, 1, 2), historyFrom))
	if err != nil || res.Status != domain.DayAlreadyProcessed {
		t.Fatalf("second refill: %+v, %v", res, err)
	}
	assertTransfers(t, pool, map[key]value{
		{2024, "200", kaspi, "100", halyk}: {"15", "0", 2},
		{2024, "100", halyk, "300", kaspi}: {"0", "7", 1},
	})
	if empty, _ := repo.EmptyDays(ctx, historyFrom); fmt.Sprint(empty) != "[2024-01-03]" {
		t.Fatalf("empty days after refill = %v", empty)
	}
}

func TestProcessDayQualityErrorPublishesNothing(t *testing.T) {
	cases := map[string]row{
		"NaN kt":       payerSide("2024-01-01", "1", halyk, "2", kaspi, "NaN"),
		"NaN dt":       recipientSide("2024-01-01", "2", kaspi, "1", halyk, "NaN"),
		"Infinity kt":  payerSide("2024-01-01", "1", halyk, "2", kaspi, "Infinity"),
		"-Infinity dt": recipientSide("2024-01-01", "2", kaspi, "1", halyk, "-Infinity"),
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			pool := setup(t)
			repo := NewAggregationRepo(pool)
			insert(t, pool, recipientSide("2024-01-01", "3", kaspi, "1", halyk, "5"), bad)

			_, err := repo.ProcessDay(context.Background(), dayInput(historyFrom, historyFrom))
			var quality *aggregation.QualityError
			if !errors.As(err, &quality) || quality.Stats.InvalidAmountRows != 1 {
				t.Fatalf("err = %v, want QualityError with one invalid row", err)
			}
			assertTransfers(t, pool, map[key]value{})
			state, err := repo.State(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !state.ProcessedThrough.IsZero() || state.DataVersion != 0 {
				t.Fatalf("state changed: %+v", state)
			}
		})
	}
}

func TestProcessDayRejectsGapsAndChangedHistory(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	processThrough(t, repo, domain.NewDate(2024, 1, 1))

	if _, err := repo.ProcessDay(context.Background(), dayInput(domain.NewDate(2024, 1, 3), historyFrom)); !errors.Is(err, aggregation.ErrContinuity) {
		t.Fatalf("gap: err = %v, want ErrContinuity", err)
	}
	in := dayInput(domain.NewDate(2024, 1, 2), historyFrom)
	in.HistoryFrom = domain.YearStart(2023)
	if _, err := repo.ProcessDay(context.Background(), in); !errors.Is(err, aggregation.ErrHistoryFromChanged) {
		t.Fatalf("history: err = %v, want ErrHistoryFromChanged", err)
	}
}

func TestProcessDayDetectsJournalStateMismatch(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	processThrough(t, repo, domain.NewDate(2024, 1, 1))
	if _, err := pool.Exec(context.Background(), `DELETE FROM aggregation_processed_day`); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ProcessDay(context.Background(), dayInput(historyFrom, historyFrom)); !errors.Is(err, aggregation.ErrIntegrity) {
		t.Fatalf("err = %v, want ErrIntegrity", err)
	}
}

func TestProcessDayBusyWhileAnotherAggregationRuns(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	ctx := context.Background()

	other, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Rollback(ctx) }()
	if _, err := other.Exec(ctx, `SELECT pg_advisory_xact_lock(71201, 1)`); err != nil {
		t.Fatal(err)
	}

	res, err := repo.ProcessDay(ctx, dayInput(historyFrom, historyFrom))
	if err != nil || res.Status != domain.DayBusy {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if _, err := repo.RebuildYear(ctx, aggregation.RebuildInput{Year: 2024}); !errors.Is(err, aggregation.ErrBusy) {
		t.Fatalf("rebuild err = %v, want ErrBusy", err)
	}
	state, _ := repo.State(ctx)
	if state.Initialized() {
		t.Fatalf("busy run changed the state: %+v", state)
	}
}

func TestRebuildYearReplacesYear(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	ctx := context.Background()
	insert(t, pool,
		recipientSide("2024-01-01", "200", kaspi, "100", halyk, "100"),
		recipientSide("2024-01-02", "300", kaspi, "100", halyk, "40"),
	)
	processThrough(t, repo, domain.NewDate(2024, 1, 3))

	// Late changes the daily catch-up cannot see: an insert into an old day,
	// a corrected amount, and a deleted row whose key must disappear.
	insert(t, pool, recipientSide("2024-01-01", "200", kaspi, "100", halyk, "1"))
	if _, err := pool.Exec(ctx, `UPDATE dm.bs_transaction_info SET amount_dt_nat = 200 WHERE amount_dt_nat = 100`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM dm.bs_transaction_info WHERE payer_biniin = '300'`); err != nil {
		t.Fatal(err)
	}
	// A row after processed_through is not included.
	insert(t, pool, recipientSide("2024-01-04", "200", kaspi, "100", halyk, "1000"))

	res, err := repo.RebuildYear(ctx, aggregation.RebuildInput{Year: 2024, Timeouts: aggregation.Timeouts{Lock: time.Second, Statement: time.Minute}})
	if err != nil {
		t.Fatal(err)
	}
	if res.DataVersion != 4 || !res.Through.Equal(domain.NewDate(2024, 1, 3)) || res.Stats.AmountDtTotal != "201" {
		t.Fatalf("result = %+v", res)
	}
	assertTransfers(t, pool, map[key]value{{2024, "200", kaspi, "100", halyk}: {"201", "0", 2}})

	var versions, jan2Rows int64
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE data_version = 4),
		       max(source_row_count) FILTER (WHERE operation_date = '2024-01-02')
		FROM aggregation_processed_day`).Scan(&versions, &jan2Rows); err != nil {
		t.Fatal(err)
	}
	if versions != 3 || jan2Rows != 0 {
		t.Fatalf("journal: %d days at version 4, 2024-01-02 rows = %d", versions, jan2Rows)
	}
	state, _ := repo.State(ctx)
	if !state.ProcessedThrough.Equal(domain.NewDate(2024, 1, 3)) || state.DataVersion != 4 {
		t.Fatalf("state = %+v", state)
	}
}

func TestRebuildYearPreconditions(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	ctx := context.Background()
	in := aggregation.RebuildInput{Year: 2024, Timeouts: aggregation.Timeouts{Lock: time.Second, Statement: time.Minute}}

	if _, err := repo.RebuildYear(ctx, in); !errors.Is(err, aggregation.ErrNotBootstrapped) {
		t.Fatalf("err = %v, want ErrNotBootstrapped", err)
	}
	processThrough(t, repo, domain.NewDate(2024, 1, 1))
	for _, year := range []int{2023, 2025} {
		in.Year = year
		if _, err := repo.RebuildYear(ctx, in); !errors.Is(err, aggregation.ErrYearNotCovered) {
			t.Fatalf("year %d: err = %v, want ErrYearNotCovered", year, err)
		}
	}
}

// request inserts a command the way the API app does.
func request(t *testing.T, pool *pgxpool.Pool, id string, year int) error {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO aggregation_command (command_id, action, year, requested_by) VALUES ($1, 'rebuild_year', $2, 'api-test')`, id, year)
	return err
}

func commandRow(t *testing.T, pool *pgxpool.Pool, id string) (status string, attempts int, result, reason *string) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		`SELECT status, attempts, result::text, error FROM aggregation_command WHERE command_id = $1`, id).
		Scan(&status, &attempts, &result, &reason)
	if err != nil {
		t.Fatal(err)
	}
	return
}

const (
	cmdA = "00000000-0000-0000-0000-00000000000a"
	cmdB = "00000000-0000-0000-0000-00000000000b"
)

func TestCommandQueueLifecycle(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	ctx := context.Background()

	if _, ok, err := repo.ClaimCommand(ctx, time.Hour); err != nil || ok {
		t.Fatalf("empty queue: ok = %v, err = %v", ok, err)
	}
	if err := request(t, pool, cmdA, 2024); err != nil {
		t.Fatal(err)
	}
	if err := request(t, pool, cmdB, 2025); err != nil {
		t.Fatal(err)
	}

	// Oldest first, marked running.
	c, ok, err := repo.ClaimCommand(ctx, time.Hour)
	if err != nil || !ok || c.ID != cmdA || c.Year != 2024 || c.Action != domain.ActionRebuildYear || c.RequestedBy != "api-test" || c.Attempts != 1 {
		t.Fatalf("claim = %+v, %v, %v", c, ok, err)
	}
	if status, _, _, _ := commandRow(t, pool, cmdA); status != "running" {
		t.Fatalf("status = %s, want running", status)
	}

	// Released: back to pending with the reason, claimed again later.
	if err := repo.ReleaseCommand(ctx, cmdA, "another aggregation is running"); err != nil {
		t.Fatal(err)
	}
	if status, _, _, reason := commandRow(t, pool, cmdA); status != "pending" || reason == nil {
		t.Fatalf("after release: %s %v", status, reason)
	}
	c, _, _ = repo.ClaimCommand(ctx, time.Hour)
	if c.ID != cmdA || c.Attempts != 2 {
		t.Fatalf("reclaim = %+v", c)
	}
	if err := repo.CompleteCommand(ctx, cmdA, domain.RebuildResult{
		Year: 2024, From: domain.NewDate(2024, 1, 1), Through: domain.NewDate(2024, 12, 31), DataVersion: 7,
		Stats: domain.StageStats{SourceRows: 5, AmountDtTotal: "1.50", AmountKtTotal: "0"},
	}); err != nil {
		t.Fatal(err)
	}
	status, _, result, reason := commandRow(t, pool, cmdA)
	if status != "done" || result == nil || reason != nil ||
		!strings.Contains(*result, `"dataVersion": "7"`) || !strings.Contains(*result, `"amountDtTotal": "1.50"`) {
		t.Fatalf("done row: %s %v %v", status, ptrStr(result), reason)
	}
	// Recording twice is refused: the row is no longer running.
	if err := repo.FailCommand(ctx, cmdA, "late"); !errors.Is(err, aggregation.ErrCommandLost) {
		t.Fatalf("second outcome err = %v, want ErrCommandLost", err)
	}

	c, _, _ = repo.ClaimCommand(ctx, time.Hour)
	if err := repo.FailCommand(ctx, c.ID, "year is outside the processed range"); err != nil {
		t.Fatal(err)
	}
	if status, _, _, reason := commandRow(t, pool, cmdB); status != "failed" || reason == nil {
		t.Fatalf("failed row: %s %v", status, reason)
	}
}

func ptrStr(s *string) string {
	if s == nil {
		return "<nil>"
	}
	return *s
}

func TestCommandOneOpenRequestPerYear(t *testing.T) {
	pool := setup(t)
	if err := request(t, pool, cmdA, 2024); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if err := request(t, pool, cmdB, 2024); !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("second open request for 2024: err = %v, want unique_violation", err)
	}
	// Once finished, the year may be requested again.
	repo := NewAggregationRepo(pool)
	c, _, _ := repo.ClaimCommand(context.Background(), time.Hour)
	if err := repo.CompleteCommand(context.Background(), c.ID, domain.RebuildResult{}); err != nil {
		t.Fatal(err)
	}
	if err := request(t, pool, cmdB, 2024); err != nil {
		t.Fatalf("request after done: %v", err)
	}
}

func TestCommandClaimSkipsLockedAndReclaimsStale(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	ctx := context.Background()
	if err := request(t, pool, cmdA, 2024); err != nil {
		t.Fatal(err)
	}

	// Another worker is in the middle of claiming the row: it is skipped, not waited for.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM aggregation_command WHERE command_id = $1 FOR UPDATE`, cmdA); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := repo.ClaimCommand(ctx, time.Hour); err != nil || ok {
		t.Fatalf("locked row claimed: ok = %v, err = %v", ok, err)
	}
	_ = tx.Rollback(ctx)

	// Claimed by a worker that then died: not taken again until it is stale.
	if _, ok, _ := repo.ClaimCommand(ctx, time.Hour); !ok {
		t.Fatal("first claim failed")
	}
	if _, ok, _ := repo.ClaimCommand(ctx, time.Hour); ok {
		t.Fatal("running command claimed again before it is stale")
	}
	if _, err := pool.Exec(ctx, `UPDATE aggregation_command SET started_at = clock_timestamp() - interval '2 hours'`); err != nil {
		t.Fatal(err)
	}
	c, ok, err := repo.ClaimCommand(ctx, time.Hour)
	if err != nil || !ok || c.Attempts != 2 {
		t.Fatalf("stale reclaim = %+v, %v, %v", c, ok, err)
	}
}

func TestRunCommandsRebuildsRequestedYear(t *testing.T) {
	pool := setup(t)
	repo := NewAggregationRepo(pool)
	insert(t, pool, recipientSide("2024-01-01", "007", kaspi, "100", halyk, "1"))
	processThrough(t, repo, domain.NewDate(2024, 1, 2))
	// A late correction in the source after the day was processed.
	insert(t, pool, recipientSide("2024-01-02", "007", kaspi, "100", halyk, "2"))
	if err := request(t, pool, cmdA, 2024); err != nil {
		t.Fatal(err)
	}

	uc := aggregation.NewUseCase(repo, aggregation.Config{
		HistoryFrom: historyFrom, Location: time.UTC, RecheckDays: 7,
		DayTimeout: time.Minute, RebuildTimeout: time.Minute, LockTimeout: time.Second,
		Attempts: 3, RetryDelay: time.Millisecond,
	})
	s, err := uc.RunCommands(context.Background())
	if err != nil || s.Done != 1 {
		t.Fatalf("summary = %+v, err = %v", s, err)
	}
	assertTransfers(t, pool, map[key]value{{2024, "007", kaspi, "100", halyk}: {"3", "0", 2}})
	if status, _, _, _ := commandRow(t, pool, cmdA); status != "done" {
		t.Fatalf("status = %s", status)
	}
}

func TestMigrateTwiceIsNoop(t *testing.T) {
	pool := setup(t)
	if err := Migrate(context.Background(), pool, migration.FS); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM aggregation_state`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("state rows = %d, err = %v", n, err)
	}
}
