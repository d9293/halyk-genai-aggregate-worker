# halyk-genai-aggregate-worker

Yearly payment sums for the Sankey diagram and the top payers / top
recipients reports: the aggregation worker. It groups the source view
`dm.v_bs_transaction_info` into `aggregation_transfer`, one row per year,
payer, payer bank (BIC), recipient and recipient bank, with
`SUM(amount_dt_nat)`, `SUM(amount_kt_nat)` and the row count. One day per
transaction; a year is recomputed when the API app asks for it. Report rules
(Sankey, top lists) are applied when reading.

The API lives in a separate project. It reads `aggregation_state` and
`aggregation_transfer` and asks for rebuilds by inserting into
`aggregation_command`. This worker owns all `aggregation_*` tables and their
migrations.

Specification: [docs/backend-tech-spec.md](docs/backend-tech-spec.md)
(analyst spec: [docs/sankey-turnover-spec.md](docs/sankey-turnover-spec.md)).

## What it does

It takes no commands, only `--config_file`, and runs until SIGTERM:

| When | What |
|---|---|
| At start | Applies pending migrations, then catch-up |
| Every `WORKER_INTERVAL` (3h) | Catch-up with a one-day buffer: every unprocessed day up to yesterday, in order, never waiting. A day without source rows is recorded empty; empty days of the last `SOURCE_RECHECK_DAYS` (7) are checked again every run and filled when the data arrives late. The first run prepares the whole history from `HISTORY_FROM` |
| `WORKER_ERROR_INTERVAL` (10m) after a failed catch-up | Catch-up again |
| Every `WORKER_COMMAND_POLL_INTERVAL` (30s) | Runs requests from `aggregation_command`, e.g. `rebuild_year` |
| Always | `GET /health` on `HEALTH_PORT` (8086) for the liveness probe: last catch-up, `processedThrough`, `emptyDays` (recent days without source data) |

Any number of replicas is safe (one aggregates at a time, a command runs once);
one is enough.

## Local run

Needs Go 1.23+ and the local infra (`~/Documents/work/projects/infra`,
`docker compose up -d --wait`). Everything lives in the infra Postgres,
database `postgres`, schema `public`, tables `aggregation_*`.

```sh
make db-source-init        # LOCAL ONLY: mock source dm.v_bs_transaction_info, 2023-01-01 .. yesterday
                           # SIZE=big: ~10M rows (about 1 min; the worker's first run ~2 min)
make run                   # the worker: migrations, history (a few seconds on the mock), then the schedule
make rebuild-year YEAR=2025   # request a rebuild the way the API app does; the running worker picks it up
make check-transfer        # check the result against the source; top payers/recipients (CLIENT=<biniin>)
curl -s localhost:8086/health
```

In GoLand: the **aggregate-worker** run configuration. Config: [dev.env](dev.env).

Start over: `make db-reset` (drops the prepared data and commands; the next run recreates them).
After `make db-source-init` reseeds the mock, run `make db-reset` too.

## Tests

```sh
make test               # unit tests (integration tests are skipped)
make test-integration   # all tests, against a throwaway postgres:17-alpine on :55433
```

## Layout

Like `halyk-genai-worker-request`: `main.go` in the root, `internal/{app,config,domain,usecase,repository/postgres}`,
migrations in `schema/postgresql/migration` (embedded, applied at startup),
SQL in `internal/repository/postgres/sql`. Details: spec section 17.
