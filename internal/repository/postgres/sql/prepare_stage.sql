-- Run through the worker transaction, after the worker lock.
-- $1: first day, inclusive; $2: end day, exclusive (YYYY-MM-DD).
-- ProcessDay passes exactly one day; rebuild_year the processed part of a year.
-- Groups the source rows by day, payer, payer bank, recipient and recipient
-- bank. NULL identifiers and bank codes become '' (key columns); filled values
-- are kept as they are. NULL amounts count as 0. NaN and ±Infinity are a
-- quality error: check validate_stage.sql before publishing.
CREATE TEMP TABLE aggregation_stage ON COMMIT DROP AS
SELECT
    date_value AS operation_date,
    EXTRACT(YEAR FROM date_value)::integer AS year,
    COALESCE(payer_biniin, '') AS payer_biniin,
    COALESCE(payer_bank, '') AS payer_bank,
    COALESCE(recipient_biniin, '') AS recipient_biniin,
    COALESCE(recipient_bank, '') AS recipient_bank,
    SUM(COALESCE(amount_dt_nat, 0)) AS amount_dt_nat,
    SUM(COALESCE(amount_kt_nat, 0)) AS amount_kt_nat,
    COUNT(*) AS source_row_count,
    COUNT(*) FILTER (
        WHERE amount_dt_nat::text IN ('NaN', 'Infinity', '-Infinity')
           OR amount_kt_nat::text IN ('NaN', 'Infinity', '-Infinity')
    ) AS invalid_amount_rows
FROM dm.v_bs_transaction_info
WHERE date_value >= $1::date
  AND date_value <  $2::date
GROUP BY 1, 2, 3, 4, 5, 6;
