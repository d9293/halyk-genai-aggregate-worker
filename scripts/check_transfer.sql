-- Checks of aggregation_transfer against the source. Read only; safe on the
-- real test database. make check-transfer [CLIENT=<biniin>] on the local infra,
-- or: psql ... -v client=<biniin> -f scripts/check_transfer.sql
-- Every "must be 0" column must be 0; anything else is information.

\pset footer off
\echo '== 1. Source side rule (whole source): every "must be 0" column must be 0'
SELECT
    count(*) AS source_rows,
    count(*) FILTER (WHERE biniin = payer_biniin AND biniin IS DISTINCT FROM recipient_biniin
                       AND COALESCE(amount_dt_nat, 0) <> 0)            AS payer_side_with_dt_must_be_0,
    count(*) FILTER (WHERE biniin = recipient_biniin AND biniin IS DISTINCT FROM payer_biniin
                       AND COALESCE(amount_kt_nat, 0) <> 0)            AS recipient_side_with_kt_must_be_0,
    count(*) FILTER (WHERE COALESCE(amount_dt_nat, 0) <> 0
                       AND COALESCE(amount_kt_nat, 0) <> 0)            AS both_amounts_must_be_0,
    count(*) FILTER (WHERE biniin IS DISTINCT FROM payer_biniin
                       AND biniin IS DISTINCT FROM recipient_biniin)   AS neither_side_must_be_0,
    count(*) FILTER (WHERE biniin = payer_biniin
                       AND biniin = recipient_biniin)                  AS own_transfers
FROM dm.v_bs_transaction_info;

\echo '== 2. Totals over the processed range: source and aggregation_transfer must match'
WITH range AS (
    SELECT history_from, processed_through FROM public.aggregation_state WHERE id = 1
),
src AS (
    SELECT count(*) AS rows,
           COALESCE(SUM(amount_dt_nat), 0) AS dt,
           COALESCE(SUM(amount_kt_nat), 0) AS kt
    FROM dm.v_bs_transaction_info, range
    WHERE date_value BETWEEN range.history_from AND range.processed_through
),
agg AS (
    SELECT COALESCE(SUM(source_row_count), 0) AS rows,
           COALESCE(SUM(amount_dt_nat), 0) AS dt,
           COALESCE(SUM(amount_kt_nat), 0) AS kt
    FROM public.aggregation_transfer
)
SELECT range.history_from, range.processed_through,
       src.rows AS source_rows, agg.rows AS counted_rows,
       src.dt - agg.dt AS dt_difference_must_be_0,
       src.kt - agg.kt AS kt_difference_must_be_0
FROM range, src, agg;

\echo '== 3. Halyk-to-Halyk rows: both sides seen, so kt must equal dt'
SELECT count(*) AS halyk_to_halyk_rows,
       count(*) FILTER (WHERE amount_kt_nat <> amount_dt_nat) AS kt_not_equal_dt_must_be_0
FROM public.aggregation_transfer
WHERE payer_bank = 'HSBKKZKX' AND recipient_bank = 'HSBKKZKX';

\echo '== 4. Compression per year'
SELECT year,
       SUM(source_row_count) AS source_rows,
       count(*) AS aggregated_rows,
       round(SUM(source_row_count)::numeric / NULLIF(count(*), 0), 1) AS rows_per_aggregate
FROM public.aggregation_transfer
GROUP BY ROLLUP (year)
ORDER BY year NULLS LAST;

-- The client for 5 and 6: CLIENT if given, otherwise the busiest recipient.
\if :{?client}
\else
SELECT recipient_biniin AS client
FROM public.aggregation_transfer
WHERE recipient_bank = 'HSBKKZKX'
GROUP BY 1 ORDER BY SUM(source_row_count) DESC LIMIT 1 \gset
\endif
\echo '== 5. Top 5 payers of client' :client 'per year (money in: amount_dt_nat)'
SELECT year, payer_biniin, payer_bank,
       SUM(amount_dt_nat) AS amount_in, SUM(source_row_count) AS payments
FROM (
    SELECT *, row_number() OVER (PARTITION BY year ORDER BY amount_dt_nat DESC) AS place
    FROM public.aggregation_transfer
    WHERE recipient_biniin = :'client' AND payer_biniin <> :'client'
) t
WHERE place <= 5
GROUP BY year, payer_biniin, payer_bank, place
ORDER BY year, place;

\echo '== 6. Top 5 recipients of client' :client 'per year (money out: amount_kt_nat)'
SELECT year, recipient_biniin, recipient_bank,
       SUM(amount_kt_nat) AS amount_out, SUM(source_row_count) AS payments
FROM (
    SELECT *, row_number() OVER (PARTITION BY year ORDER BY amount_kt_nat DESC) AS place
    FROM public.aggregation_transfer
    WHERE payer_biniin = :'client' AND recipient_biniin <> :'client'
) t
WHERE place <= 5
GROUP BY year, recipient_biniin, recipient_bank, place
ORDER BY year, place;
