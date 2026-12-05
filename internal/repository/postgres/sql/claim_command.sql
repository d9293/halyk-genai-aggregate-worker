-- Claims the oldest open command for this worker and commits at once, so the
-- API app sees status running while the command executes.
-- A command left running longer than $1 seconds belongs to a worker that died
-- (its rebuild transaction rolled back) and is claimed again.
-- SKIP LOCKED: several worker pods never claim the same row.
UPDATE public.aggregation_command AS c
SET status      = 'running',
    started_at  = clock_timestamp(),
    attempts    = c.attempts + 1
WHERE c.command_id = (
    SELECT command_id
    FROM public.aggregation_command
    WHERE status = 'pending'
       OR (status = 'running' AND started_at < clock_timestamp() - make_interval(secs => $1::double precision))
    ORDER BY created_at
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING c.command_id::text, c.action, c.year, c.requested_by, c.attempts;
