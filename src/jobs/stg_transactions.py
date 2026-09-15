"""Curated job: transactions detail.

Ab Initio source: `dml/transaction_detail.dml` bound to the transactions extract
in `scripts/run_daily_orders.ksh`. The DML is a nested record — header fields
plus `record[item_count] line_items` — which the legacy graph flattens/reformats
into one row per line item before the curated load.

PySpark equivalent: the extract in `data/raw/transactions.dat` is already the
flattened header form of that record (one line per line item, header fields
repeated), so the "flatten/reformat" here is a typed select that keeps one
curated row per source line-item row (1:1 fan-out, header fields repeated).
txn_timestamp is parsed to a real TIMESTAMP (DML datetime("YYYY-MM-DD HH24:MI:SS")).
All source rows are preserved — no filtering, no dedup.

DML defaults reproduced value-for-value:
    channel       null("UNKNOWN") -> blank becomes the literal 'UNKNOWN', never NULL
    merchant_name null("")        -> blank stays ""
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import dml
from src.common.io import write_table


def transform(spark: SparkSession) -> DataFrame:
    txns = dml.trimmed(dml.read_transactions(spark))
    return txns.select(
        "txn_id",
        F.to_timestamp("txn_timestamp", "yyyy-MM-dd HH:mm:ss").alias("txn_timestamp"),
        "customer_id",
        "txn_type",
        "merchant_name",
        "merchant_category",
        "amount",
        "item_count",
        "sku",
        "quantity",
        "line_total",
        # Source-faithful: DML declares channel as null("UNKNOWN") - blank => literal
        # 'UNKNOWN', never NULL.
        F.coalesce(
            F.nullif(F.trim(F.col("channel")), F.lit("")), F.lit("UNKNOWN")
        ).alias("channel"),
    )


def run(spark: SparkSession, namespace: str) -> str:
    df = transform(spark)
    return write_table(df, namespace, "curated", "transactions")
