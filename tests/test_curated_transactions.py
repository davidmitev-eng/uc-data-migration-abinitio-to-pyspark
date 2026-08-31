"""End-to-end test for the converted transactions detail pipeline.

Builds the full pipeline (the three jobs on `main` plus the converted curated
transactions job) into an isolated namespace and asserts every transactions
reconciliation control PASSes, plus the source-faithful facts of
`dml/transaction_detail.dml` the conversion has to reproduce.
"""

from __future__ import annotations

import shutil

import pytest
from pyspark.sql import functions as F

from src.common import dml
from src.common.io import OUT_ROOT, layer_path
from src.common.spark import build_spark
from src.jobs import curated_transactions, mart_daily_orders, stg_customers, stg_orders
from verify.reconcile import Reconciler

NS = "pytest_txn"

TRANSACTIONS_CONTROLS = [
    "transactions_channel_parity",
    "transactions_extract_shape",
    "transactions_completeness",
    "transactions_control_total",
    "transactions_channel_value_parity",
    "transactions_merchant_name_default_parity",
    "transactions_line_item_parity",
    "transactions_refund_details_parity",
    "transactions_decimal_scale_parity",
    "transactions_row_hash_parity",
]


@pytest.fixture(scope="module", autouse=True)
def built_namespace():
    spark = build_spark("pytest-txn-build")
    spark.sparkContext.setLogLevel("ERROR")
    stg_customers.run(spark, NS)
    stg_orders.run(spark, NS)
    mart_daily_orders.run(spark, NS)
    curated_transactions.run(spark, NS)
    spark.stop()
    yield
    shutil.rmtree(OUT_ROOT / NS, ignore_errors=True)


@pytest.fixture(scope="module")
def curated():
    spark = build_spark("pytest-txn-read")
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.parquet(layer_path(NS, "curated", "transactions"))
    df.cache()
    df.count()
    yield df
    spark.stop()


def test_curated_transactions_exists():
    assert (OUT_ROOT / NS / "curated" / "transactions").exists()


def test_all_transactions_controls_pass():
    rec = Reconciler(NS)
    rec.run()
    results = {r.name: r for r in rec.results}
    for name in TRANSACTIONS_CONTROLS:
        assert name in results, f"{name} control missing"
        assert results[name].status == "PASS", f"{name}: {results[name].detail}"


def test_row_count_matches_source(curated):
    assert curated.count() == 40


def test_channel_default_applied(curated):
    assert curated.where(F.col("channel") == dml.TXN_CHANNEL_DEFAULT).count() == 6
    assert (
        curated.where(
            F.col("channel").isNull() | (F.trim(F.col("channel")) == "")
        ).count()
        == 0
    )


def test_merchant_name_never_null(curated):
    assert curated.where(F.col("merchant_name").isNull()).count() == 0


def test_refund_details_absent_from_extract(curated):
    refunds = curated.where(F.col("txn_type") == dml.TXN_REFUND_TYPE)
    assert refunds.count() == 13
    assert (
        refunds.where(
            F.col("original_txn_id").isNotNull() | F.col("refund_reason").isNotNull()
        ).count()
        == 0
    )


def test_line_item_ordinals_are_zero_based(curated):
    assert curated.where(F.col("line_item_ordinal") != 0).count() == 0


def test_dml_decimal_precision(curated):
    dtypes = dict(curated.dtypes)
    assert dtypes["amount"] == "decimal(10,2)"
    assert dtypes["line_total"] == "decimal(8,2)"


def test_cdc_hash_distinguishes_null_and_empty_values():
    spark = build_spark("pytest-txn-hash-unit")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        base = spark.range(1).select(
            F.lit("2024-01-15 11:47:12").cast("timestamp").alias("txn_timestamp"),
            F.lit(1001).cast("long").alias("customer_id"),
            F.lit(1).cast("int").alias("txn_type"),
            F.lit("MERCHANT_A").alias("merchant_name"),
            F.lit("Retail").alias("merchant_category"),
            F.lit("10.00").cast("decimal(10,2)").alias("amount"),
            F.lit(1).cast("int").alias("item_count"),
            F.lit("SKU-100").alias("sku"),
            F.lit(1).cast("int").alias("quantity"),
            F.lit("10.00").cast("decimal(8,2)").alias("line_total"),
            F.lit(None).cast("long").alias("original_txn_id"),
            F.lit(None).cast("string").alias("refund_reason"),
            F.lit("WEB").alias("channel"),
        )

        channel_null = (
            curated_transactions.with_row_hash(
                base.withColumn("channel", F.lit(None).cast("string"))
            )
            .select("row_hash")
            .first()["row_hash"]
        )
        channel_empty = (
            curated_transactions.with_row_hash(base.withColumn("channel", F.lit("")))
            .select("row_hash")
            .first()["row_hash"]
        )
        assert channel_null != channel_empty

        original_null = (
            curated_transactions.with_row_hash(
                base.withColumn("original_txn_id", F.lit(None).cast("long"))
            )
            .select("row_hash")
            .first()["row_hash"]
        )
        original_zero = (
            curated_transactions.with_row_hash(
                base.withColumn("original_txn_id", F.lit(0).cast("long"))
            )
            .select("row_hash")
            .first()["row_hash"]
        )
        assert original_null != original_zero

        reason_null = (
            curated_transactions.with_row_hash(
                base.withColumn("refund_reason", F.lit(None).cast("string"))
            )
            .select("row_hash")
            .first()["row_hash"]
        )
        reason_empty = (
            curated_transactions.with_row_hash(
                base.withColumn("refund_reason", F.lit(""))
            )
            .select("row_hash")
            .first()["row_hash"]
        )
        assert reason_null != reason_empty
    finally:
        spark.stop()
