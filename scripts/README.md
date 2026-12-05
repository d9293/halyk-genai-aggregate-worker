# SQL scripts

The app creates and updates its own tables at startup (goose, embedded
migrations); nothing here is needed to run it.

| Script | What it does |
|---|---|
| `inspect_source.sql` | Read-only diagnostics of the source: relation type, partition key, indexes and the plan of one day's aggregation (`EXPLAIN`, no execution). Run on the real source before the performance pilot. |
| `check_transfer.sql` | Read-only checks of `aggregation_transfer` against the source: side rule, totals, kt = dt for Halyk-to-Halyk rows, compression per year, top 5 payers/recipients of one client. `make check-transfer [CLIENT=…]`; safe on the real test database. |
| `local/dm_source.sql` | **Local only.** Mock of the Data Engineering source `dm.bs_transaction_info` and view `dm.v_bs_transaction_info` with deterministic test data that follows the Data Engineering side rule (payer side in kt, recipient side in dt, two rows for Halyk-to-Halyk payments), plus payments abroad. `make db-source-init`. Never run against a real database. |
