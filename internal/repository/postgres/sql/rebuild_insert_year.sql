-- rebuild_year: insert the recomputed year from the stage (replace, not add).
-- The stage holds only days of that year; vanished keys were already deleted.
INSERT INTO public.aggregation_transfer (
    year, payer_biniin, payer_bank, recipient_biniin, recipient_bank,
    amount_dt_nat, amount_kt_nat, source_row_count
)
SELECT
    year, payer_biniin, payer_bank, recipient_biniin, recipient_bank,
    SUM(amount_dt_nat), SUM(amount_kt_nat), SUM(source_row_count)::bigint
FROM aggregation_stage
GROUP BY 1, 2, 3, 4, 5;
