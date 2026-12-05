-- $1: обработанный день; $2: ожидаемая предыдущая data_version.
-- Должна вернуться ровно одна строка, иначе ROLLBACK.
UPDATE public.aggregation_state
SET
    processed_through = $1::date,
    bootstrap_complete = bootstrap_complete
        OR COALESCE($1::date >= bootstrap_through, false),
    data_version = data_version + 1,
    updated_at = clock_timestamp()
WHERE id = 1
  AND data_version = $2::bigint
  AND history_from IS NOT NULL
  AND (
      (processed_through IS NULL AND $1::date = history_from)
      OR $1::date = processed_through + 1
  )
RETURNING data_version, processed_through, bootstrap_complete;
