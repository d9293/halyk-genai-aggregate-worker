-- PostgreSQL 17. Диагностика перед замером агрегации.
-- Представление по спецификации: dm.v_bs_transaction_info.
-- Запросы не изменяют данные. EXPLAIN без ANALYZE не выполняет агрегацию.

-- 1. Тип исходной таблицы и ключ её партиционирования.
-- relkind: p = partitioned table, r = обычная таблица, f = foreign table.
SELECT
    c.oid::regclass AS source_relation,
    c.relkind,
    c.relispartition AS is_partition,
    pg_get_partkeydef(c.oid) AS partition_key,
    pg_get_expr(c.relpartbound, c.oid) AS partition_bound
FROM pg_class AS c
WHERE c.oid = 'dm.bs_transaction_info'::regclass;

-- 2. Индексы самой исходной таблицы.
-- Пустой результат не исключает отдельных индексов на дочерних партициях.
SELECT
    schemaname,
    tablename,
    indexname,
    indexdef
FROM pg_indexes
WHERE schemaname = 'dm'
  AND tablename = 'bs_transaction_info'
ORDER BY indexname;

-- 3. План суточной агрегации, БЕЗ выполнения: тот же запрос, что
-- internal/repository/postgres/sql/prepare_stage.sql (aggregation_transfer).
-- Пример одного дня; замените обе границы на известный день с данными.
-- Константы дат помогают увидеть, какие партиции выберет планировщик.
EXPLAIN (VERBOSE, COSTS ON, SETTINGS ON)
SELECT
    date_value AS operation_date,
    EXTRACT(YEAR FROM date_value)::integer AS year,
    COALESCE(payer_biniin, '') AS payer_biniin,
    COALESCE(payer_bank, '') AS payer_bank,
    COALESCE(recipient_biniin, '') AS recipient_biniin,
    COALESCE(recipient_bank, '') AS recipient_bank,
    SUM(COALESCE(amount_dt_nat, 0)) AS amount_dt_nat,
    SUM(COALESCE(amount_kt_nat, 0)) AS amount_kt_nat,
    COUNT(*) AS source_row_count
FROM dm.v_bs_transaction_info
WHERE date_value >= DATE '2026-12-02'
  AND date_value <  DATE '2026-12-03'
GROUP BY 1, 2, 3, 4, 5, 6;
