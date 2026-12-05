-- LOCAL DEVELOPMENT ONLY. A stand-in for the Data Engineering source:
-- dm.bs_transaction_info (structure from docs/table.md) and the view
-- dm.v_bs_transaction_info the worker reads. In production both belong to
-- Data Engineering; the app never creates or changes schema dm.
--
-- make db-source-init runs this on the infra Postgres. Rerunnable: it drops and
-- recreates the mock with deterministic data from 2023-01-01 to yesterday.
-- After reseeding, run make db-reset: the prepared sums are then stale.
--
-- The data behaves like the real source as Data Engineering describes it:
-- every row is one payment seen from the account of a Halyk (HSBKKZKX) client,
-- and biniin is that client.
--   * Halyk client pays:     biniin = payer_biniin,     amount in amount_kt*.
--   * Halyk client receives: biniin = recipient_biniin, amount in amount_dt*.
--   * Both are Halyk clients: two rows for the same payment, one per side.
-- Size (psql variables, defaults in brackets): payments_per_day [150],
-- clients [300] Halyk clients, counterparties [2000] at other banks (each
-- always at the same bank). make db-source-init SIZE=big: about 10 million
-- rows (6 500 payments a day, 20 000 clients, 100 000 counterparties). Most payments go to a client's few regular counterparties
-- (salaries, rent, suppliers), so yearly grouping collapses many rows.
-- Edge cases: own transfers (payer = recipient), payments abroad with empty
-- recipient fields (NULL and '' alternate), zero and negative amounts.

\if :{?payments_per_day} \else \set payments_per_day 150 \endif
\if :{?clients} \else \set clients 300 \endif
\if :{?counterparties} \else \set counterparties 2000 \endif
\echo 'mock source:' :payments_per_day 'payments a day,' :clients 'clients,' :counterparties 'counterparties'

BEGIN;
SET LOCAL synchronous_commit = off;

CREATE SCHEMA IF NOT EXISTS dm;

DROP VIEW IF EXISTS dm.v_bs_transaction_info;
DROP TABLE IF EXISTS dm.bs_transaction_info;

CREATE TABLE dm.bs_transaction_info (
    date_value          date,
    date_change         timestamp DEFAULT CURRENT_DATE,
    biniin              varchar(50),
    currency            varchar(50),
    amount_dt           numeric,
    amount_dt_nat       numeric,
    amount_kt           numeric,
    amount_kt_nat       numeric,
    payer_biniin        varchar(50),
    payer_name          varchar(1000),
    payer_bank          varchar(50),
    payer_bank_name     varchar(200),
    recipient_biniin    varchar(50),
    recipient_name      varchar(1000),
    recipient_bank      varchar(50),
    recipient_bank_name varchar(200),
    knp                 varchar(5),
    knp_name            varchar(500),
    payment_purpose     text,
    sign_internet_div   numeric
);

-- Plain SELECT of all fields without filters, as agreed with Data Engineering.
CREATE VIEW dm.v_bs_transaction_info AS
SELECT * FROM dm.bs_transaction_info;

WITH banks(idx, bic, name) AS (
    VALUES
        (0, 'HSBKKZKX', 'АО "Народный Банк Казахстана"'),
        (1, 'CASPKZKA', 'АО "Kaspi Bank"'),
        (2, 'IRTYKZKA', 'АО "ForteBank"'),
        (3, 'KCJBKZKX', 'АО "Банк ЦентрКредит"'),
        (4, 'TSESKZKA', 'АО "First Heartland Jusan Bank"'),
        (5, 'KSNVKZKA', 'АО "Freedom Bank Kazakhstan"'),
        (6, 'BRKEKZKA', 'АО "Bereke Bank"'),
        (7, 'INLMKZKA', 'АО "Home Credit Bank"')
),
seed AS (
    SELECT
        day::date AS day,
        n,
        abs(hashtext(day::date::text || ':' || n)) AS h
    FROM generate_series(DATE '2023-01-01', CURRENT_DATE - 1, interval '1 day') AS day,
         generate_series(1, :payments_per_day) AS n
),
kinds AS (
    SELECT
        s.*,
        (s.h / 101) % :clients AS client,
        CASE
            WHEN s.h % 200 = 0 THEN 'own'
            WHEN s.h % 100 < 10 THEN 'halyk'     -- between two Halyk clients
            WHEN s.h % 100 < 70 THEN 'regular'   -- one of the client's 5 counterparties
            ELSE 'oneoff'                        -- any counterparty
        END AS kind,
        (s.h / 7) % 2 = 0 AS outgoing,
        CASE
            WHEN s.h % 97 = 0 THEN 0
            ELSE round(((s.h % 500000) + 1)::numeric * 37 / 10, 2)
        END * CASE WHEN s.h % 89 = 0 THEN -1 ELSE 1 END AS amount
    FROM seed AS s
),
payments AS (
    SELECT
        k.day, k.n, k.amount,
        '0310400' || lpad(k.client::text, 5, '0') AS client_id,
        k.kind, k.outgoing,
        -- Halyk partner of a Halyk-to-Halyk payment: one of 3 regular ones.
        '0310400' || lpad(((k.client + 1 + (k.h / 11) % 3) % :clients)::text, 5, '0') AS partner_id,
        cp.id AS cp,
        1 + cp.id % 7 AS cp_bank_idx,
        k.kind IN ('regular', 'oneoff') AND k.outgoing AND (k.h / 19) % 25 = 0 AS abroad
    FROM kinds AS k
    CROSS JOIN LATERAL (
        SELECT CASE WHEN k.kind = 'regular'
            THEN (k.client * 13 + (k.h / 11) % 5) % :counterparties
            ELSE (k.h / 17) % :counterparties END AS id
    ) AS cp
),
sides AS (
    -- One payment: payer, recipient and which of them are Halyk clients.
    SELECT
        p.day, p.n, p.amount,
        CASE
            WHEN p.kind = 'own' THEN p.client_id
            WHEN p.kind = 'halyk' THEN CASE WHEN p.outgoing THEN p.client_id ELSE p.partner_id END
            WHEN p.outgoing THEN p.client_id
            ELSE '9' || lpad(p.cp::text, 11, '0')
        END AS payer,
        CASE WHEN p.kind IN ('own', 'halyk') OR p.outgoing THEN 0 ELSE p.cp_bank_idx END AS payer_bank_idx,
        CASE
            WHEN p.kind = 'own' THEN p.client_id
            WHEN p.kind = 'halyk' THEN CASE WHEN p.outgoing THEN p.partner_id ELSE p.client_id END
            WHEN p.abroad THEN NULL
            WHEN p.outgoing THEN '9' || lpad(p.cp::text, 11, '0')
            ELSE p.client_id
        END AS recipient,
        CASE
            WHEN p.kind IN ('own', 'halyk') THEN 0
            WHEN p.abroad THEN NULL
            WHEN p.outgoing THEN p.cp_bank_idx
            ELSE 0
        END AS recipient_bank_idx,
        p.kind IN ('own', 'halyk') OR p.outgoing AS halyk_payer,
        p.kind IN ('own', 'halyk') OR NOT p.outgoing AS halyk_recipient
    FROM payments AS p
),
rows AS (
    SELECT s.*, true AS payer_side FROM sides AS s WHERE s.halyk_payer
    UNION ALL
    SELECT s.*, false FROM sides AS s WHERE s.halyk_recipient
)
INSERT INTO dm.bs_transaction_info (
    date_value, date_change, biniin, currency,
    amount_dt, amount_dt_nat, amount_kt, amount_kt_nat,
    payer_biniin, payer_name, payer_bank, payer_bank_name,
    recipient_biniin, recipient_name, recipient_bank, recipient_bank_name,
    knp, knp_name, payment_purpose, sign_internet_div
)
SELECT
    r.day,
    r.day::timestamp,
    CASE WHEN r.payer_side THEN r.payer ELSE r.recipient END,
    'KZT',
    CASE WHEN r.payer_side THEN 0 ELSE r.amount END,
    CASE WHEN r.payer_side THEN 0 ELSE r.amount END,
    CASE WHEN r.payer_side THEN r.amount ELSE 0 END,
    CASE WHEN r.payer_side THEN r.amount ELSE 0 END,
    r.payer,
    'ТОО "' || r.payer || '"',
    pb.bic,
    pb.name,
    -- Abroad: identifier, bank and name are empty; NULL and '' alternate.
    CASE WHEN r.recipient IS NULL AND r.n % 2 = 1 THEN '' ELSE r.recipient END,
    CASE WHEN r.recipient IS NULL THEN 'Foreign Ltd' ELSE 'ТОО "' || r.recipient || '"' END,
    CASE WHEN r.recipient IS NULL AND r.n % 2 = 1 THEN '' ELSE rb.bic END,
    CASE WHEN r.recipient IS NULL THEN 'Deutsche Bank AG' ELSE rb.name END,
    '710',
    'Оплата за товары и услуги',
    'Оплата по договору №' || r.n,
    1
FROM rows AS r
JOIN banks AS pb ON pb.idx = r.payer_bank_idx
LEFT JOIN banks AS rb ON rb.idx = r.recipient_bank_idx;

-- The index after the load: much faster than maintaining it row by row.
CREATE INDEX bs_transaction_info_date_value_idx ON dm.bs_transaction_info (date_value);
ANALYZE dm.bs_transaction_info;

COMMIT;

SELECT
    count(*) AS rows,
    min(date_value) AS first_day,
    max(date_value) AS last_day,
    count(*) FILTER (WHERE biniin = payer_biniin) AS payer_side_rows,
    count(*) FILTER (WHERE biniin = recipient_biniin) AS recipient_side_rows,
    count(*) FILTER (WHERE recipient_biniin IS NULL OR recipient_biniin = '') AS abroad_rows
FROM dm.v_bs_transaction_info;
