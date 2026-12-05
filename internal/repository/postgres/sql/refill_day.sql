-- Refill of a day that was processed empty and has source rows now.
-- $1: the day; $2: new data_version. Same transaction as apply_stage.sql and
-- rebuild_bump_version.sql; the journal row was locked and checked empty.
UPDATE public.aggregation_processed_day AS target
SET
    source_row_count = stage.source_row_count,
    aggregate_row_count = stage.aggregate_row_count,
    amount_dt_total = stage.amount_dt_total,
    amount_kt_total = stage.amount_kt_total,
    data_version = $2::bigint,
    processed_at = clock_timestamp()
FROM (
    SELECT
        COALESCE(SUM(source_row_count), 0)::bigint AS source_row_count,
        COUNT(*)::bigint AS aggregate_row_count,
        COALESCE(SUM(amount_dt_nat), 0) AS amount_dt_total,
        COALESCE(SUM(amount_kt_nat), 0) AS amount_kt_total
    FROM aggregation_stage
    WHERE operation_date = $1::date
) AS stage
WHERE target.operation_date = $1::date
  AND target.source_row_count = 0;
