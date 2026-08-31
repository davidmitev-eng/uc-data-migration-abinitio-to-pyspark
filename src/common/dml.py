"""Ab Initio DML record layouts expressed as PySpark schemas + readers.

Each function maps one legacy DML record definition (from the
`ts-python-abinitio-etl` repo's `dml/` directory) to a PySpark ``StructType`` and
reads the corresponding flat file from ``data/raw/`` using the same delimiter the
DML declares. This is the direct analogue of an Ab Initio *input file* component
bound to a ``.dml`` record format.

DML -> Spark type rules used here:
    decimal(...)  -> LongType for ids/counts, DecimalType(p, s) for money
    string(...)   -> StringType
    date(...)     -> DateType
    datetime(...) -> TimestampType

Delimiters come straight from the DML:
    customer.dml / customer_address.dml -> comma-delimited
    order extract / account_balance.dml -> pipe-delimited
    transaction_detail.dml              -> pipe-delimited (flattened header)
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

RAW_DIR = Path(__file__).resolve().parent.parent.parent / "data" / "raw"


# customer.dml + customer_address.dml, comma-delimited
CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_id", LongType(), False),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("street", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip", StringType(), True),
        StructField("status", StringType(), True),
    ]
)

# order extract, pipe-delimited (account_balance.dml-style decimal("|") layout)
ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), False),
        StructField("customer_id", LongType(), True),
        StructField("order_date", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("item_count", IntegerType(), True),
        StructField("amount", DecimalType(12, 2), True),
        StructField("currency", StringType(), True),
    ]
)

# DML defaults declared by transaction_detail.dml, reproduced verbatim by the
# transactions conversion (src/jobs/curated_transactions.py).
TXN_MERCHANT_NAME_DEFAULT = ""  # string(",", null("")) merchant_name
TXN_CHANNEL_DEFAULT = "UNKNOWN"  # string("\n", null("UNKNOWN")) channel
TXN_REFUND_TYPE = 2  # DML: if (txn_type == 2) record ... end refund_details
TXN_FIELDS_PER_LINE = 12  # physical pipe fields carried by every extract line
TXN_LINE_ITEMS_PER_ROW = 1  # physical (sku, quantity, line_total) triples per line

# transaction_detail.dml, pipe-delimited flattened header.
#
# Source-faithful divergences from the DML text (reproduced, not corrected):
#   * The DML declares comma field delimiters and string("\n") for the trailing
#     channel field, but the actual extract in data/raw/transactions.dat is
#     pipe-delimited, so it is read with sep="|".
#   * The DML declares decimal(",") txn_id, yet every extract value is
#     alphanumeric ("TXN001"), so txn_id is StringType, not a decimal.
#   * The nested merchant_info record is physically inline in the extract (no
#     record markers), so its three fields are positional top-level fields here.
#   * amount is decimal("10.2") and line_total decimal("8.2") in the DML; the
#     precision/scale below matches the DML exactly.
TRANSACTION_SCHEMA = StructType(
    [
        StructField("txn_id", StringType(), False),
        StructField("txn_timestamp", StringType(), True),
        StructField("customer_id", LongType(), True),
        StructField("txn_type", IntegerType(), True),
        StructField("merchant_name", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("amount", DecimalType(10, 2), True),
        StructField("item_count", IntegerType(), True),
        StructField("sku", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("line_total", DecimalType(8, 2), True),
        StructField("channel", StringType(), True),
    ]
)


def _read_delimited(
    spark: SparkSession, filename: str, schema: StructType, sep: str
) -> DataFrame:
    path = str(RAW_DIR / filename)
    return (
        spark.read.option("sep", sep)
        .option("header", "false")
        # Ab Initio reads blank fields as empty strings, not nulls. Disable
        # Spark's default empty-string->null coercion so the null("...") DML
        # defaults are applied deliberately in the conversion, not implicitly.
        .option("emptyValue", "")
        .option("nullValue", "\u0000")
        .schema(schema)
        .csv(path)
    )


def read_customers(spark: SparkSession) -> DataFrame:
    """Read customers.dat per customer.dml + customer_address.dml (comma-delimited)."""
    return _read_delimited(spark, "customers.dat", CUSTOMER_SCHEMA, ",")


def read_orders(spark: SparkSession) -> DataFrame:
    """Read orders.dat per the order extract layout (pipe-delimited)."""
    return _read_delimited(spark, "orders.dat", ORDER_SCHEMA, "|")


def read_transactions(spark: SparkSession) -> DataFrame:
    """Read transactions.dat per transaction_detail.dml (pipe-delimited)."""
    return _read_delimited(spark, "transactions.dat", TRANSACTION_SCHEMA, "|")


def read_transactions_lines(spark: SparkSession) -> DataFrame:
    """Read transactions.dat as raw text with its physical field count per line.

    Used by the reconciliation harness to prove nothing in the DML record is
    silently dropped on read: the DML's conditional refund_details record and its
    record[item_count] line_items vector would both add fields, so the field count
    per line is the evidence for what the extract physically carries.
    """
    path = str(RAW_DIR / "transactions.dat")
    return spark.read.text(path).select(
        F.split(F.col("value"), "\\|").getItem(0).alias("txn_id"),
        F.size(F.split(F.col("value"), "\\|")).alias("n_fields"),
    )


def trimmed(df: DataFrame) -> DataFrame:
    """Trim string columns — Ab Initio fixed/delimited reads do not pad here, but
    this guards against stray whitespace from hand-edited extracts."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, F.trim(F.col(field.name)))
    return df
