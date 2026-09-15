# Reconciliation Report — namespace `dev`

Source (`data/raw/`) -> target (`out/dev/`) controls proving the
converted PySpark tables reproduce the legacy Ab Initio extract's intent.
FAIL blocks the migration; SKIP means a prerequisite (e.g. the live-converted
transactions pipeline) has not been produced yet.

| Control | Result | Detail |
|---|---|---|
| `customers_completeness` | PASS | source customers = 50, staging customers = 50 |
| `orders_completeness` | PASS | source orders = 80, staging orders = 80 |
| `orders_control_total` | PASS | source SUM(amount) = 8492.04, mart SUM(total_amount) = 8492.04 |
| `orders_daily_parity` | PASS | 0 order_date(s) diverge between source and mart |
| `transactions_completeness` | PASS | source line-item rows = 40 (40 txn_ids), curated rows = 40 (40 txn_ids) |
| `transactions_control_total` | PASS | source SUM(amount) = 6446.72, curated SUM(amount) = 6446.72; SUM(line_total) 2884.88 vs 2884.88 |
| `transactions_channel_parity` | PASS | 0 transaction(s) with NULL/blank channel (expected the DML default 'UNKNOWN') |

**7 passed, 0 failed, 0 skipped.**
