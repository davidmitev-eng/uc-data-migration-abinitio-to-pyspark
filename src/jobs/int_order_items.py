"""Intermediate job: order items (order_items.dml -> one row per item).

Ab Initio source: dml/order_items.dml — a variable-length nested-array record
(order_id, item_count, item_names[item_count], item_quantities[item_count],
order_status). The PySpark equivalent of unrolling the [item_count] arrays is
an explode producing one row per item, with the array ordinal preserved
(1-based, as Ab Initio vector indexing exposes positions).

SOURCE-PARITY DIVERGENCE (flagged, not fixed — see src/common/dml.py): the
estate's only order extract (data/raw/orders.dat) is the flat pipe-delimited
layout, not the order_items.dml array layout. It carries item_count but no
item_names/item_quantities arrays, so this job explodes on item_count and
leaves item_name/item_quantity NULL rather than fabricating values. order_id
is carried as the extract's string key (the DML declares decimal).
order_items.dml declares no null(...) default clauses, so there are no DML
defaults to apply. order_status is carried verbatim from the extract (no
recasing), matching the DML's plain string("\n") field. Orders with
item_count = 0 produce zero item rows (a zero-length DML vector).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common import dml
from src.common.io import write_table


def transform(spark: SparkSession) -> DataFrame:
    orders = dml.trimmed(dml.read_orders(spark))
    ordinals = orders.select(
        "order_id",
        "item_count",
        "order_status",
        # Spark's sequence(1, 0) would count down; a zero-length DML vector must
        # yield no rows, so only build the ordinal sequence when item_count > 0
        # (explode drops the NULL branch).
        F.explode(
            F.when(
                F.col("item_count") > 0,
                F.sequence(F.lit(1), F.col("item_count")),
            )
        ).alias("item_ordinal"),
    )
    return ordinals.select(
        "order_id",
        "item_ordinal",
        F.lit(None).cast("string").alias("item_name"),
        F.lit(None).cast("long").alias("item_quantity"),
        "order_status",
        "item_count",
    )


def run(spark: SparkSession, namespace: str) -> str:
    df = transform(spark)
    return write_table(df, namespace, "intermediate", "order_items")
