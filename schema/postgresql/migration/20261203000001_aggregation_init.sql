-- All halyk-genai-aggregate-worker tables: aggregation_transfer,
-- aggregation_processed_day, aggregation_state. They live in the public schema
-- of the shared database; the aggregation_ prefix keeps them apart from other
-- applications' objects. The source dm.v_bs_transaction_info is read only.
-- Column meanings: docs/backend-tech-spec.md, section 6.

-- +goose Up

-- Yearly sums of the source rows per payer and recipient with their banks.
-- biniin is not kept: which amount is filled tells the side (payer side:
-- amount_kt_nat, recipient side: amount_dt_nat), so the two source rows of a
-- payment between two Halyk clients merge into one row with both sums. Never
-- add kt + dt: that counts such payments twice. Missing identifiers and bank
-- codes are stored as '' (key columns); NULL amounts count as 0.
CREATE TABLE public.aggregation_transfer (
    year             integer NOT NULL,
    payer_biniin     varchar(50) NOT NULL,
    payer_bank       varchar(50) NOT NULL,
    recipient_biniin varchar(50) NOT NULL,
    recipient_bank   varchar(50) NOT NULL,
    amount_dt_nat    numeric NOT NULL,
    amount_kt_nat    numeric NOT NULL,
    source_row_count bigint NOT NULL CHECK (source_row_count >= 0),
    updated_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (
        year, payer_biniin, payer_bank, recipient_biniin, recipient_bank
    )
);

CREATE TABLE public.aggregation_processed_day (
    operation_date      date PRIMARY KEY,
    source_row_count    bigint NOT NULL CHECK (source_row_count >= 0),
    aggregate_row_count bigint NOT NULL CHECK (aggregate_row_count >= 0),
    amount_dt_total     numeric NOT NULL,
    amount_kt_total     numeric NOT NULL,
    data_version        bigint NOT NULL CHECK (data_version > 0),
    processed_at        timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.aggregation_state (
    id                  smallint PRIMARY KEY CHECK (id = 1),
    history_from        date,
    bootstrap_through   date,
    processed_through   date,
    bootstrap_complete  boolean NOT NULL DEFAULT false,
    data_version        bigint NOT NULL DEFAULT 0 CHECK (data_version >= 0),
    updated_at          timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (
        history_from IS NULL
        OR (
            EXTRACT(MONTH FROM history_from) = 1
            AND EXTRACT(DAY FROM history_from) = 1
        )
    ),
    CHECK (
        bootstrap_through IS NULL
        OR (history_from IS NOT NULL AND bootstrap_through >= history_from)
    ),
    CHECK (
        processed_through IS NULL
        OR (history_from IS NOT NULL AND processed_through >= history_from)
    ),
    CHECK (
        NOT bootstrap_complete
        OR (
            bootstrap_through IS NOT NULL
            AND processed_through IS NOT NULL
            AND processed_through >= bootstrap_through
        )
    )
);

INSERT INTO public.aggregation_state (id) VALUES (1);

-- +goose Down
-- Удаляет производные данные и прогресс обработки.
-- Для production rollback приложения сохранять данные и схему этой миграции.
DROP TABLE public.aggregation_state;
DROP TABLE public.aggregation_processed_day;
DROP TABLE public.aggregation_transfer;
