-- rebuild-year: новая версия данных. processed_through и bootstrap_through
-- не меняются. $1: ожидаемая предыдущая data_version.
-- Должна вернуться ровно одна строка, иначе ROLLBACK.
UPDATE public.aggregation_state
SET
    data_version = data_version + 1,
    updated_at = clock_timestamp()
WHERE id = 1
  AND data_version = $1::bigint
RETURNING data_version;
