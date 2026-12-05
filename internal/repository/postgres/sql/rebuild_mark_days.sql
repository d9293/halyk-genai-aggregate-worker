-- rebuild_year: replace the journal counters of every day of [$1, $2),
-- empty days included. $3: new data_version.
-- Every day of the range must already be journaled: the updated row count
-- must equal the number of days, otherwise ROLLBACK (integrity error).
UPDATE public.aggregation_processed_day AS target
SET
    source_row_count = recomputed.source_row_count,
    aggregate_row_count = recomputed.aggregate_row_count,
    amount_dt_total = recomputed.amount_dt_total,
    amount_kt_total = recomputed.amount_kt_total,
    data_version = $3::bigint,
    processed_at = clock_timestamp()
FROM (
    SELECT
        days.day::date AS operation_date,
        COALESCE(stage.source_row_count, 0)::bigint AS source_row_count,
        COALESCE(stage.aggregate_row_count, 0)::bigint AS aggregate_row_count,
        COALESCE(stage.amount_dt_total, 0) AS amount_dt_total,
        COALESCE(stage.amount_kt_total, 0) AS amount_kt_total
    FROM generate_series($1::date, $2::date - 1, interval '1 day') AS days(day)
    LEFT JOIN (
        SELECT
            operation_date,
            SUM(source_row_count) AS source_row_count,
            COUNT(*) AS aggregate_row_count,
            SUM(amount_dt_nat) AS amount_dt_total,
            SUM(amount_kt_nat) AS amount_kt_total
        FROM aggregation_stage
        GROUP BY operation_date
    ) AS stage ON stage.operation_date = days.day::date
) AS recomputed
WHERE target.operation_date = recomputed.operation_date;
