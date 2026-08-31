"""Curated job: transaction line-item detail.

Ab Initio source: `dml/transaction_detail.dml` (the record layout, its nested
merchant_info record, its `record[item_count] line_items` vector, its conditional
`refund_details` record and its `null(...)` defaults), orchestrated by
`scripts/run_daily_orders.ksh`.

Target: `out/<namespace>/curated/transactions` — one curated row per line item,
carrying the line item's array ordinal.

Source-faithful divergences reproduced here (flagged, never silently fixed):
  1. The DML declares comma delimiters and `string("\n")` for channel, but the
     extract is pipe-delimited (see src/common/dml.py).
  2. `decimal(",") txn_id` holds alphanumeric values ("TXN001") -> StringType.
  3. The nested merchant_info record is inline in the extract -> positional
     top-level fields.
  4. `record[item_count] line_items` can hold many triples, but the extract
     carries exactly ONE (sku, quantity, line_total) triple per line while
     item_count is literally 1 on every row and quantity ranges 1-3. Multi-item
     transactions are therefore not representable in this extract: the flatten
     fans out to exactly one curated row per transaction and the multiplicity
     lives in `quantity`, not in extra line items.
  5. The conditional `refund_details` record (`if (txn_type == 2)`) is absent
     from the extract — every line carries exactly 12 fields even for the 13
     txn_type == 2 rows — so original_txn_id / refund_reason are emitted NULL.
     Nothing is fabricated.
  6. DML precision is honoured exactly: amount decimal("10.2"),
     line_total decimal("8.2").
  7. `channel` has `null("UNKNOWN")`: a blank channel is the literal "UNKNOWN".
  8. `merchant_name` has `null("")`: a blank merchant_name is the empty string.

`scripts/run_daily_orders.ksh` contributes nothing else to convert: it never
references transaction_detail.dml, and the PSETs it names
(orders_extract/orders_cdc/orders_prod.pset) do not exist in the estate (only
customer_cdc, orders_pipeline, orders_staging do). Its `set -e` plus `RC=$?`
taken after a `tee` pipeline also makes its failure check dead code. Only its
4-phase shape and the CDC phase's `-partition 4` are mirrored (see `run`).

CDC hashing follows `graphs/cdc_processor.py` `CDCProcessor._row_hash`: md5 over
the non-key columns rendered as strings and joined with "||".
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import dml
from src.common.io import write_table

# Legacy CDC contract (graphs/cdc_processor.py): the key columns identify a row,
# every other column takes part in the change-detection hash.
CDC_KEY_COLUMNS = ["txn_id", "line_item_ordinal"]
CDC_COMPARE_COLUMNS = [
    "txn_timestamp",
    "customer_id",
    "txn_type",
    "merchant_name",
    "merchant_category",
    "amount",
    "item_count",
    "sku",
    "quantity",
    "line_total",
    "original_txn_id",
    "refund_reason",
    "channel",
]
# Timestamps must render the way the legacy pandas str() rendering did, i.e. with
# a space-separated second-precision format rather than Spark's default cast.
CDC_TIMESTAMP_COLUMNS = {"txn_timestamp"}
# pandas' astype(str) renders a missing value as a non-empty, dtype-dependent
# sentinel, so a NULL and an empty string are distinct inputs to the legacy
# hash. Reproduce that distinction per compare column.
CDC_NUMERIC_COLUMNS = {
    "customer_id",
    "txn_type",
    "amount",
    "item_count",
    "quantity",
    "line_total",
    "original_txn_id",
}
CDC_NULL_SENTINEL_NUMERIC = "nan"  # pandas float/NA -> 'nan'
CDC_NULL_SENTINEL_TIMESTAMP = "NaT"  # pandas NaT -> 'NaT'
CDC_NULL_SENTINEL_STRING = "None"  # pandas object None -> 'None'

CURATED_COLUMNS = [
    "txn_id",
    "txn_timestamp",
    "customer_id",
    "txn_type",
    "merchant_name",
    "merchant_category",
    "amount",
    "item_count",
    "line_item_ordinal",
    "sku",
    "quantity",
    "line_total",
    "original_txn_id",
    "refund_reason",
    "channel",
]


def canonical_str(col_name: str) -> Column:
    """Render one compare column the way `CDCProcessor._row_hash` rendered it.

    The legacy hash cast every compare value to str() before joining. NULLs must
    therefore render as a non-empty, dtype-dependent sentinel so NULL and ""
    hash differently; coalesce to the sentinel because concat_ws would otherwise
    silently skip a NULL and shift the joined string. The exact pandas spelling
    for a column that is all-NULL in the extract (original_txn_id,
    refund_reason) is not recoverable from the estate because pandas' dtype for a
    field that never appears is undefined. These sentinels reproduce the
    distinction, not byte-identical legacy hash values.
    """
    col = F.col(col_name)
    rendered = (
        F.date_format(col, "yyyy-MM-dd HH:mm:ss")
        if col_name in CDC_TIMESTAMP_COLUMNS
        else col.cast("string")
    )
    sentinel = (
        CDC_NULL_SENTINEL_TIMESTAMP
        if col_name in CDC_TIMESTAMP_COLUMNS
        else (
            CDC_NULL_SENTINEL_NUMERIC
            if col_name in CDC_NUMERIC_COLUMNS
            else CDC_NULL_SENTINEL_STRING
        )
    )
    return F.coalesce(rendered, F.lit(sentinel))


def with_row_hash(df: DataFrame) -> DataFrame:
    """Add the CDC change-detection hash: md5 of the "||"-joined non-key columns.

    Semantically equivalent to the legacy `CDCProcessor._row_hash`. The NULL
    sentinels preserve the legacy distinction between NULL and "". The exact
    pandas spelling for all-NULL columns cannot be recovered from the estate, so
    legacy hash values are not directly byte-comparable to these.
    """
    return df.withColumn(
        "row_hash",
        F.md5(F.concat_ws("||", *[canonical_str(c) for c in CDC_COMPARE_COLUMNS])),
    )


def transform(spark: SparkSession) -> DataFrame:
    txns = dml.trimmed(dml.read_transactions(spark))

    # DML null(...) defaults: blank is an empty string in Ab Initio, and the
    # null(...) clause substitutes the default — so a blank never becomes NULL.
    txns = txns.withColumn(
        "merchant_name",
        F.coalesce(
            F.nullif(F.trim(F.col("merchant_name")), F.lit("")),
            F.lit(dml.TXN_MERCHANT_NAME_DEFAULT),
        ),
    ).withColumn(
        "channel",
        F.coalesce(
            F.nullif(F.trim(F.col("channel")), F.lit("")),
            F.lit(dml.TXN_CHANNEL_DEFAULT),
        ),
    )

    # datetime("YYYY-MM-DD HH24:MI:SS") -> TimestampType.
    txns = txns.withColumn(
        "txn_timestamp", F.to_timestamp(F.col("txn_timestamp"), "yyyy-MM-dd HH:mm:ss")
    )

    # record[item_count] line_items: built as a real DML vector and exploded, so
    # the flatten is an array explode rather than a rename. The extract carries
    # exactly one triple per line (divergence 4), so the array has one element.
    txns = txns.withColumn(
        "line_items",
        F.array(
            F.struct(
                F.col("sku").alias("sku"),
                F.col("quantity").alias("quantity"),
                F.col("line_total").alias("line_total"),
            )
        ),
    )
    exploded = txns.select(
        "*",
        # 0-based ordinal, matching Ab Initio DML vector indexing (line_items[0]).
        F.posexplode(F.col("line_items")).alias("line_item_ordinal", "line_item"),
    )

    return exploded.select(
        "txn_id",
        "txn_timestamp",
        "customer_id",
        "txn_type",
        "merchant_name",
        "merchant_category",
        "amount",
        "item_count",
        "line_item_ordinal",
        F.col("line_item.sku").alias("sku"),
        F.col("line_item.quantity").alias("quantity"),
        F.col("line_item.line_total").alias("line_total"),
        # The conditional refund_details record is absent from the extract even
        # for txn_type == 2 rows (divergence 5): emit NULLs, never fabricate.
        F.lit(None).cast("long").alias("original_txn_id"),
        F.lit(None).cast("string").alias("refund_reason"),
        "channel",
    )


def run(spark: SparkSession, namespace: str) -> str:
    df = with_row_hash(transform(spark))
    # Mirrors the wrapper's CDC phase `-partition 4` (partition-by-key on the
    # transaction key), the Ab Initio m_partition analogue.
    return write_table(
        df.repartition(4, "txn_id"), namespace, "curated", "transactions"
    )
