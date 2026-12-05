-- aggregation_command: requests from the API app to the worker. The API app
-- inserts a row (status pending); the worker claims it, runs it and records
-- the outcome. The worker owns this table and its migrations; the API app
-- only inserts and reads rows. Column meanings: docs/backend-tech-spec.md, 6.5.

-- +goose Up
CREATE TABLE public.aggregation_command (
    command_id   uuid PRIMARY KEY,
    action       text NOT NULL CHECK (action IN ('rebuild_year')),
    year         integer NOT NULL CHECK (year BETWEEN 1 AND 9999),
    requested_by text NOT NULL,
    status       text NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'running', 'done', 'failed')),
    attempts     integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    result       jsonb,
    error        text,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at   timestamptz,
    finished_at  timestamptz,
    CHECK (status <> 'running' OR started_at IS NOT NULL),
    CHECK (status NOT IN ('done', 'failed') OR finished_at IS NOT NULL)
);

-- At most one open request per year: a second insert for the same year while
-- one is pending or running fails with unique_violation (23505), which the
-- API app reports as "already requested".
CREATE UNIQUE INDEX aggregation_command_open_year
    ON public.aggregation_command (action, year)
    WHERE status IN ('pending', 'running');

-- The worker's queue scan.
CREATE INDEX aggregation_command_queue
    ON public.aggregation_command (created_at)
    WHERE status IN ('pending', 'running');

-- +goose Down
DROP TABLE public.aggregation_command;
