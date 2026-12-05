-- rebuild_year, replace step: delete the whole year. $1: year.
-- Same transaction as rebuild_insert_year.sql and the stage checks.
DELETE FROM public.aggregation_transfer
WHERE year = $1::integer;
