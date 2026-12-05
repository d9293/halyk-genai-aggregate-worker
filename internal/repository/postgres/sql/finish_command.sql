-- Records the outcome of a claimed command.
-- $1 command_id, $2 status (done | failed | pending), $3 result jsonb (done),
-- $4 error text (failed, or the reason a command went back to pending).
-- pending returns the command to the queue: another aggregation held the
-- worker lock, a temporary database error, or the worker is stopping.
UPDATE public.aggregation_command
SET status      = $2::text,
    result      = $3::jsonb,
    error       = $4,
    started_at  = CASE WHEN $2::text = 'pending' THEN NULL ELSE started_at END,
    finished_at = CASE WHEN $2::text = 'pending' THEN NULL ELSE clock_timestamp() END
WHERE command_id = $1::uuid
  AND status = 'running';
