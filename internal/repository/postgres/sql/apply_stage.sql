-- ProcessDay: add the day's stage to the yearly sums. Only after the stage
-- checks passed and the day is not in the journal: applying twice doubles it.
-- rebuild_year uses rebuild_insert_year.sql (replace, not add).
INSERT INTO public.aggregation_transfer AS target (
    year, payer_biniin, payer_bank, recipient_biniin, recipient_bank,
    amount_dt_nat, amount_kt_nat, source_row_count
)
SELECT
    year, payer_biniin, payer_bank, recipient_biniin, recipient_bank,
    SUM(amount_dt_nat), SUM(amount_kt_nat), SUM(source_row_count)::bigint
FROM aggregation_stage
GROUP BY 1, 2, 3, 4, 5
ON CONFLICT (year, payer_biniin, payer_bank, recipient_biniin, recipient_bank)
DO UPDATE SET
    amount_dt_nat = target.amount_dt_nat + EXCLUDED.amount_dt_nat,
    amount_kt_nat = target.amount_kt_nat + EXCLUDED.amount_kt_nat,
    source_row_count = target.source_row_count + EXCLUDED.source_row_count,
    updated_at = clock_timestamp();
