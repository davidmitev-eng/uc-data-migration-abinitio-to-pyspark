"""Curated job: transaction detail.

Ab Initio source: the transactions graph invoked from `scripts/run_daily_orders.ksh`
reads the transaction extract bound to `dml/transaction_detail.dml`, whose record
layout is not flat:

    merchant_info            nested record (merchant_name, merchant_category, amount)
    line_items[item_count]   variable-length record array (sku, quantity, line_total)
    refund_details           conditional record, only present when txn_type == 2
    merchant_name            string(",",  null(""))
    channel                  string("\\n", null("UNKNOWN"))

PySpark equivalent: rebuild the nested record and the variable-length array from
the delimited extract, then flatten `line_items` to one curated row per line item
(`posexplode`, so the array ordinal is preserved as `line_item_seq`). The DML
`null(...)` defaults are applied explicitly — Ab Initio reads a blank delimited
field as an empty string and substitutes the default, so blanks must never reach
the curated table as NULL.

Source-faithful quirks reproduced here (flagged, not corrected):

* `merchant_info.amount` is the transaction-level total and is carried on every
  exploded line-item row; it is therefore not additive across the curated table.
  Sum it over distinct `txn_id` when tying out to the source extract.
* the conditional `refund_details` block has no representation in the extract, so
  `original_txn_id` / `refund_reason` are NULL even for `txn_type == 2` rows. The
  legacy graph had nothing else to read either — this is the source's own gap.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType

from src.common import dml
from src.common.io import write_table


def _dml_default(column: str, default: str):
    """Apply a DML `null(<default>)` clause: blank or missing becomes the default."""
    col = F.col(column)
    return F.when(col.isNull() | (F.trim(col) == ""), F.lit(default)).otherwise(col)


def transform(spark: SparkSession) -> DataFrame:
    txns = dml.read_transactions(spark)

    # merchant_info nested record + line_items[item_count] variable-length array,
    # rebuilt from the delimited extract exactly as the DML declares them.
    nested = txns.select(
        "txn_id",
        F.to_timestamp("txn_timestamp", "yyyy-MM-dd HH:mm:ss").alias("txn_timestamp"),
        "customer_id",
        "txn_type",
        F.struct(
            _dml_default("merchant_name", dml.TXN_MERCHANT_NAME_DEFAULT).alias(
                "merchant_name"
            ),
            F.col("merchant_category").alias("merchant_category"),
            F.col("amount").alias("amount"),
        ).alias("merchant_info"),
        "item_count",
        F.array(
            F.struct(
                F.col("sku").alias("sku"),
                F.col("quantity").alias("quantity"),
                F.col("line_total").alias("line_total"),
            )
        ).alias("line_items"),
        # Conditional `if (txn_type == 2) record ... end refund_details` — declared
        # by the DML but absent from the extract, so it lands NULL for every row.
        F.struct(
            F.lit(None).cast(LongType()).alias("original_txn_id"),
            F.lit(None).cast(StringType()).alias("refund_reason"),
        ).alias("refund_details"),
        _dml_default("channel", dml.TXN_CHANNEL_DEFAULT).alias("channel"),
    )

    return nested.select(
        "txn_id",
        "txn_timestamp",
        "customer_id",
        "txn_type",
        F.col("merchant_info.merchant_name").alias("merchant_name"),
        F.col("merchant_info.merchant_category").alias("merchant_category"),
        F.col("merchant_info.amount").alias("amount"),
        "item_count",
        F.posexplode("line_items").alias("line_item_pos", "line_item"),
        F.col("refund_details.original_txn_id").alias("original_txn_id"),
        F.col("refund_details.refund_reason").alias("refund_reason"),
        "channel",
    ).select(
        "txn_id",
        "txn_timestamp",
        "customer_id",
        "txn_type",
        "merchant_name",
        "merchant_category",
        "amount",
        "item_count",
        (F.col("line_item_pos") + 1).alias("line_item_seq"),
        F.col("line_item.sku").alias("sku"),
        F.col("line_item.quantity").alias("quantity"),
        F.col("line_item.line_total").alias("line_total"),
        "original_txn_id",
        "refund_reason",
        "channel",
    )


def run(spark: SparkSession, namespace: str) -> str:
    df = transform(spark)
    return write_table(df, namespace, "curated", "transactions")
