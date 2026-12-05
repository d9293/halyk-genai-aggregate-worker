-- Same transaction. invalid_amount_rows > 0 => ROLLBACK, nothing is published.
-- Totals are decimal strings; money is never converted to float.
SELECT
    COALESCE(SUM(source_row_count), 0)::bigint AS source_row_count,
    COUNT(*)::bigint AS aggregate_row_count,
    COALESCE(SUM(amount_dt_nat), 0)::text AS amount_dt_total,
    COALESCE(SUM(amount_kt_nat), 0)::text AS amount_kt_total,
    COALESCE(SUM(invalid_amount_rows), 0)::bigint AS invalid_amount_rows
FROM aggregation_stage;
