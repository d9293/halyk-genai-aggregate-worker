-- $1: processed day; $2: state.data_version + 1.
-- Same transaction as apply_stage.sql and advance_state.sql.
-- An empty day is journaled too, with zero counters.
INSERT INTO public.aggregation_processed_day (
    operation_date, source_row_count, aggregate_row_count,
    amount_dt_total, amount_kt_total, data_version
)
SELECT
    $1::date,
    COALESCE(SUM(source_row_count), 0)::bigint,
    COUNT(*)::bigint,
    COALESCE(SUM(amount_dt_nat), 0),
    COALESCE(SUM(amount_kt_nat), 0),
    $2::bigint
FROM aggregation_stage
WHERE operation_date = $1::date;
