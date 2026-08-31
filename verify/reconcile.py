#!/usr/bin/env python3
"""
reconcile.py — source -> target reconciliation report for the Ab Initio -> PySpark
migration.

Why this exists
---------------
The point of the migration is not to produce *some* PySpark output — it is to
produce output we can *trust* reproduces what the legacy Ab Initio graphs would
have produced. Because there is no live Co>Operating System runtime here, "trust"
is established the way an Ab Initio analyst established it: deterministic
reconciliation controls (row counts, control totals, per-key parity, domain
coverage) between the raw source extracts and the converted PySpark tables.

Each control reads the **source** straight from ``data/raw/`` (via the DML-derived
readers) and the **target** from ``out/<namespace>/`` (the converted parquet
tables), then compares them. A control returns FAIL on any divergence, SKIP when
a prerequisite (e.g. the live-converted transactions curated table) has not been
produced yet, and PASS otherwise. The script exits non-zero if any control FAILs,
so it doubles as a CI / pre-merge gate.

Controls present on ``main`` cover the customer and orders pipelines; the
transactions detail controls below were added with that conversion. Converting a
new program (customer-CDC) adds its matching controls here — see
.workshop/playbooks/abinitio-to-pyspark-conversion.devin.md and
.agents/skills/abinitio-to-pyspark-conversion/SKILL.md for the contract.

Usage:
    python verify/reconcile.py --namespace dev
    python verify/reconcile.py --namespace run1 --report reconciliation_report.md
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass, field
from pathlib import Path

# Make 'src' importable when run as a script (python verify/reconcile.py).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F  # noqa: E402

from src.common import dml  # noqa: E402
from src.common.io import OUT_ROOT, layer_path  # noqa: E402
from src.common.spark import build_spark  # noqa: E402
from src.jobs.curated_transactions import (  # noqa: E402
    CDC_COMPARE_COLUMNS,
    with_row_hash,
)


@dataclass
class CheckResult:
    name: str
    status: str  # PASS | FAIL | SKIP
    detail: str = ""
    metrics: dict = field(default_factory=dict)


class Reconciler:
    def __init__(self, namespace: str):
        self.ns = namespace
        self.spark = build_spark(f"reconcile-{namespace}")
        self.spark.sparkContext.setLogLevel("ERROR")
        self.results: list[CheckResult] = []

    def _target_exists(self, layer: str, table: str) -> bool:
        return (Path(layer_path(self.ns, layer, table))).exists()

    def _read_target(self, layer: str, table: str):
        return self.spark.read.parquet(layer_path(self.ns, layer, table))

    # ------------------------------------------------------------------ checks
    def check_customers_completeness(self):
        """Staging customers must equal the source customer population (no loss)."""
        expected = dml.read_customers(self.spark).count()
        if not self._target_exists("staging", "customers"):
            self.results.append(
                CheckResult(
                    "customers_completeness",
                    "SKIP",
                    "staging.customers not produced yet",
                )
            )
            return
        actual = self._read_target("staging", "customers").count()
        ok = expected == actual
        self.results.append(
            CheckResult(
                "customers_completeness",
                "PASS" if ok else "FAIL",
                f"source customers = {expected}, staging customers = {actual}",
                {"expected": expected, "actual": actual},
            )
        )

    def check_orders_completeness(self):
        """Staging orders must equal the source order population (no loss/fan-out)."""
        expected = dml.read_orders(self.spark).count()
        if not self._target_exists("staging", "orders"):
            self.results.append(
                CheckResult(
                    "orders_completeness", "SKIP", "staging.orders not produced yet"
                )
            )
            return
        actual = self._read_target("staging", "orders").count()
        ok = expected == actual
        self.results.append(
            CheckResult(
                "orders_completeness",
                "PASS" if ok else "FAIL",
                f"source orders = {expected}, staging orders = {actual}",
                {"expected": expected, "actual": actual},
            )
        )

    def check_orders_control_total(self):
        """Total order amount in the daily mart must tie out to the source extract."""
        if not self._target_exists("marts", "daily_orders"):
            self.results.append(
                CheckResult(
                    "orders_control_total",
                    "SKIP",
                    "marts.daily_orders not produced yet",
                )
            )
            return
        src_total = dml.read_orders(self.spark).agg(F.sum("amount")).collect()[0][0]
        mart_total = (
            self._read_target("marts", "daily_orders")
            .agg(F.sum("total_amount"))
            .collect()[0][0]
        )
        ok = src_total == mart_total
        self.results.append(
            CheckResult(
                "orders_control_total",
                "PASS" if ok else "FAIL",
                f"source SUM(amount) = {src_total}, mart SUM(total_amount) = {mart_total}",
                {"expected": str(src_total), "actual": str(mart_total)},
            )
        )

    def check_orders_daily_parity(self):
        """Per order_date, the mart's count and total must match the source — per
        value, not just in aggregate."""
        if not self._target_exists("marts", "daily_orders"):
            self.results.append(
                CheckResult(
                    "orders_daily_parity", "SKIP", "marts.daily_orders not produced yet"
                )
            )
            return
        src = (
            dml.read_orders(self.spark)
            .groupBy("order_date")
            .agg(F.count("*").alias("s_count"), F.sum("amount").alias("s_total"))
        )
        mart = self._read_target("marts", "daily_orders").select(
            F.col("order_date").cast("string").alias("order_date"),
            "order_count",
            "total_amount",
        )
        joined = src.join(mart, "order_date", "full_outer")
        mismatches = joined.where(
            (F.col("s_count") != F.col("order_count"))
            | (F.col("s_total") != F.col("total_amount"))
            | F.col("s_count").isNull()
            | F.col("order_count").isNull()
        )
        n_bad = mismatches.count()
        ok = n_bad == 0
        self.results.append(
            CheckResult(
                "orders_daily_parity",
                "PASS" if ok else "FAIL",
                f"{n_bad} order_date(s) diverge between source and mart",
                {"mismatched_dates": n_bad},
            )
        )

    def check_transactions_channel_parity(self):
        """Live-converted control: the curated transactions table must apply the
        DML default channel = null("UNKNOWN") — a blank source channel becomes the
        literal 'UNKNOWN', never NULL. SKIPs until the transactions pipeline is
        converted (see the playbook's worked example)."""
        if not self._target_exists("curated", "transactions"):
            self.results.append(
                CheckResult(
                    "transactions_channel_parity",
                    "SKIP",
                    "curated.transactions not produced yet (live conversion target)",
                )
            )
            return
        nulls = (
            self._read_target("curated", "transactions")
            .where(F.col("channel").isNull() | (F.trim(F.col("channel")) == ""))
            .count()
        )
        ok = nulls == 0
        self.results.append(
            CheckResult(
                "transactions_channel_parity",
                "PASS" if ok else "FAIL",
                f"{nulls} transaction(s) with NULL/blank channel "
                f"(expected the DML default 'UNKNOWN')",
                {"null_channels": nulls},
            )
        )

    # --------------------------------------------- transactions detail controls
    _TXN_SKIP = "curated.transactions not produced yet (live conversion target)"

    def _skip_transactions(self, name: str) -> bool:
        if self._target_exists("curated", "transactions"):
            return False
        self.results.append(CheckResult(name, "SKIP", self._TXN_SKIP))
        return True

    def _source_transactions(self):
        """Source transactions with the DML null(...) defaults applied, read from
        data/raw via the DML-derived reader."""
        src = dml.trimmed(dml.read_transactions(self.spark))
        blank_channel = F.col("channel").isNull() | (F.trim(F.col("channel")) == "")
        blank_merchant = F.col("merchant_name").isNull() | (
            F.trim(F.col("merchant_name")) == ""
        )
        return src.withColumn("channel_is_blank", blank_channel).withColumn(
            "merchant_name_is_blank", blank_merchant
        )

    def check_transactions_extract_shape(self):
        """Every raw transactions line must carry exactly TXN_FIELDS_PER_LINE pipe
        fields. This is the evidence that the DML's conditional refund_details
        record and any extra line_items triples are genuinely absent from the
        extract rather than silently mis-parsed by the conversion."""
        if self._skip_transactions("transactions_extract_shape"):
            return
        lines = dml.read_transactions_lines(self.spark)
        total = lines.count()
        offending = lines.where(
            F.col("n_fields") != F.lit(dml.TXN_FIELDS_PER_LINE)
        ).count()
        ok = offending == 0
        self.results.append(
            CheckResult(
                "transactions_extract_shape",
                "PASS" if ok else "FAIL",
                f"{total} source line(s), {offending} with a field count != "
                f"{dml.TXN_FIELDS_PER_LINE} (absent conditional refund_details and "
                f"a single line-item triple per line)",
                {
                    "source_lines": total,
                    "offending_lines": offending,
                    "expected_fields": dml.TXN_FIELDS_PER_LINE,
                },
            )
        )

    def check_transactions_completeness(self):
        """Curated transactions must be the source population fanned out by the
        physical line-item count — no silent row loss, no unexpected fan-out."""
        if self._skip_transactions("transactions_completeness"):
            return
        src = dml.read_transactions(self.spark)
        src_rows = src.count()
        src_keys = src.select("txn_id").distinct().count()
        tgt = self._read_target("curated", "transactions")
        tgt_rows = tgt.count()
        tgt_keys = tgt.select("txn_id").distinct().count()
        expected_rows = src_rows * dml.TXN_LINE_ITEMS_PER_ROW
        ok = tgt_rows == expected_rows and tgt_keys == src_keys
        self.results.append(
            CheckResult(
                "transactions_completeness",
                "PASS" if ok else "FAIL",
                f"source rows = {src_rows} x {dml.TXN_LINE_ITEMS_PER_ROW} line item(s) "
                f"= {expected_rows} expected, curated rows = {tgt_rows}; "
                f"distinct txn_id source = {src_keys}, curated = {tgt_keys}",
                {
                    "expected_rows": expected_rows,
                    "actual_rows": tgt_rows,
                    "source_txn_ids": src_keys,
                    "curated_txn_ids": tgt_keys,
                },
            )
        )

    def check_transactions_control_total(self):
        """Two control totals must both tie out to the source extract: the per-txn
        header amount (deduplicated across the line-item fan-out) and the per-line
        quantity * line_total reconstruction."""
        if self._skip_transactions("transactions_control_total"):
            return
        src_total = (
            dml.read_transactions(self.spark).agg(F.sum("amount")).collect()[0][0]
        )
        tgt = self._read_target("curated", "transactions")
        header_total = (
            tgt.groupBy("txn_id")
            .agg(F.first("amount").alias("amount"))
            .agg(F.sum("amount"))
            .collect()[0][0]
        )
        line_total = tgt.agg(F.sum(F.col("quantity") * F.col("line_total"))).collect()[
            0
        ][0]
        ok = src_total == header_total and src_total == line_total
        self.results.append(
            CheckResult(
                "transactions_control_total",
                "PASS" if ok else "FAIL",
                f"source SUM(amount) = {src_total}, curated per-txn header "
                f"SUM(amount) = {header_total}, curated SUM(quantity * line_total) "
                f"= {line_total}",
                {
                    "source_amount": str(src_total),
                    "curated_header_amount": str(header_total),
                    "curated_line_amount": str(line_total),
                },
            )
        )

    def check_transactions_channel_value_parity(self):
        """Per-value channel parity against the DML default channel =
        null("UNKNOWN"): a blank source channel must be the literal 'UNKNOWN' and
        any other value must be carried verbatim. Also proves the default class is
        actually exercised, so the control is not vacuous."""
        if self._skip_transactions("transactions_channel_value_parity"):
            return
        src = self._source_transactions().select(
            F.col("txn_id").alias("s_txn_id"),
            F.col("channel").alias("s_channel"),
            "channel_is_blank",
        )
        tgt = self._read_target("curated", "transactions").select("txn_id", "channel")
        joined = tgt.join(src, tgt["txn_id"] == src["s_txn_id"], "inner")
        expected = F.when(
            F.col("channel_is_blank"), F.lit(dml.TXN_CHANNEL_DEFAULT)
        ).otherwise(F.col("s_channel"))
        mismatches = joined.where(~F.col("channel").eqNullSafe(expected)).count()
        src_blank = src.where(F.col("channel_is_blank")).count()
        tgt_defaulted = joined.where(F.col("channel_is_blank")).count()
        ok = mismatches == 0 and tgt_defaulted == src_blank and src_blank > 0
        self.results.append(
            CheckResult(
                "transactions_channel_value_parity",
                "PASS" if ok else "FAIL",
                f"{mismatches} row(s) whose channel diverges from the source value; "
                f"source blank channels = {src_blank}, curated rows carrying the "
                f"'{dml.TXN_CHANNEL_DEFAULT}' default = {tgt_defaulted} "
                f"(must be > 0 or the default class is untested)",
                {
                    "mismatches": mismatches,
                    "source_blank_channels": src_blank,
                    "defaulted_rows": tgt_defaulted,
                },
            )
        )

    def check_transactions_merchant_name_default_parity(self):
        """Per-value merchant_name parity against the DML default null(""): a
        blank source merchant_name must be the empty string, never NULL. The
        default class is currently unexercised in the extract (0 blanks), which is
        allowed — a NULL is not."""
        if self._skip_transactions("transactions_merchant_name_default_parity"):
            return
        src = self._source_transactions().select(
            F.col("txn_id").alias("s_txn_id"),
            F.col("merchant_name").alias("s_merchant_name"),
            "merchant_name_is_blank",
        )
        tgt = self._read_target("curated", "transactions").select(
            "txn_id", "merchant_name"
        )
        nulls = tgt.where(F.col("merchant_name").isNull()).count()
        joined = tgt.join(src, tgt["txn_id"] == src["s_txn_id"], "inner")
        expected = F.when(
            F.col("merchant_name_is_blank"), F.lit(dml.TXN_MERCHANT_NAME_DEFAULT)
        ).otherwise(F.col("s_merchant_name"))
        mismatches = joined.where(~F.col("merchant_name").eqNullSafe(expected)).count()
        defaulted = joined.where(F.col("merchant_name_is_blank")).count()
        ok = nulls == 0 and mismatches == 0
        self.results.append(
            CheckResult(
                "transactions_merchant_name_default_parity",
                "PASS" if ok else "FAIL",
                f"{nulls} NULL merchant_name(s) (expected the DML default ''), "
                f"{mismatches} row(s) diverging from the source value; "
                f"{defaulted} row(s) exercised the blank -> '' default",
                {
                    "null_merchant_names": nulls,
                    "mismatches": mismatches,
                    "defaulted_rows": defaulted,
                },
            )
        )

    def check_transactions_line_item_parity(self):
        """The line_items flatten must produce contiguous 0-based ordinals with
        exactly TXN_LINE_ITEMS_PER_ROW element(s) per txn_id, and curated
        item_count must carry the source value verbatim — the DML array-length
        divergence (item_count is 1 while quantity ranges 1-3) is preserved, not
        corrected."""
        if self._skip_transactions("transactions_line_item_parity"):
            return
        tgt = self._read_target("curated", "transactions")
        per_key = tgt.groupBy("txn_id").agg(
            F.count("*").alias("n_lines"),
            F.min("line_item_ordinal").alias("min_ord"),
            F.max("line_item_ordinal").alias("max_ord"),
            F.countDistinct("line_item_ordinal").alias("n_distinct_ord"),
        )
        bad_ordinals = per_key.where(
            (F.col("n_lines") != F.lit(dml.TXN_LINE_ITEMS_PER_ROW))
            | (F.col("min_ord") != F.lit(0))
            | (F.col("max_ord") != F.lit(dml.TXN_LINE_ITEMS_PER_ROW - 1))
            | (F.col("n_distinct_ord") != F.col("n_lines"))
        ).count()
        src = dml.read_transactions(self.spark).select(
            F.col("txn_id").alias("s_txn_id"),
            F.col("item_count").alias("s_item_count"),
        )
        joined = tgt.select("txn_id", "item_count").join(
            src, F.col("txn_id") == F.col("s_txn_id"), "inner"
        )
        item_count_mismatches = joined.where(
            ~F.col("item_count").eqNullSafe(F.col("s_item_count"))
        ).count()
        declared_vs_physical = src.where(
            ~F.col("s_item_count").eqNullSafe(F.lit(dml.TXN_LINE_ITEMS_PER_ROW))
        ).count()
        ok = bad_ordinals == 0 and item_count_mismatches == 0
        self.results.append(
            CheckResult(
                "transactions_line_item_parity",
                "PASS" if ok else "FAIL",
                f"{bad_ordinals} txn_id(s) without contiguous 0-based ordinals of "
                f"length {dml.TXN_LINE_ITEMS_PER_ROW}, {item_count_mismatches} "
                f"row(s) whose item_count diverges from the source; "
                f"{declared_vs_physical} source txn(s) declare an item_count that "
                f"differs from the physical triple count "
                f"({dml.TXN_LINE_ITEMS_PER_ROW})",
                {
                    "bad_ordinal_keys": bad_ordinals,
                    "item_count_mismatches": item_count_mismatches,
                    "item_count_vs_physical_triples": declared_vs_physical,
                },
            )
        )

    def check_transactions_refund_details_parity(self):
        """The DML's conditional refund_details record is absent from the extract,
        so every curated row must carry NULL original_txn_id / refund_reason while
        the txn_type == 2 population is preserved exactly. A non-NULL refund field
        means the conversion fabricated data."""
        if self._skip_transactions("transactions_refund_details_parity"):
            return
        src_refunds = (
            dml.read_transactions(self.spark)
            .where(F.col("txn_type") == F.lit(dml.TXN_REFUND_TYPE))
            .count()
        )
        tgt = self._read_target("curated", "transactions")
        tgt_refunds = tgt.where(F.col("txn_type") == F.lit(dml.TXN_REFUND_TYPE)).count()
        fabricated = tgt.where(
            F.col("original_txn_id").isNotNull() | F.col("refund_reason").isNotNull()
        ).count()
        ok = src_refunds == tgt_refunds and fabricated == 0
        self.results.append(
            CheckResult(
                "transactions_refund_details_parity",
                "PASS" if ok else "FAIL",
                f"source txn_type == {dml.TXN_REFUND_TYPE} rows = {src_refunds}, "
                f"curated = {tgt_refunds}; {fabricated} row(s) with a non-NULL "
                f"refund field (the extract carries no refund_details record)",
                {
                    "source_refunds": src_refunds,
                    "curated_refunds": tgt_refunds,
                    "fabricated_refund_rows": fabricated,
                },
            )
        )

    def check_transactions_decimal_scale_parity(self):
        """The curated money columns must carry the DML precision/scale exactly:
        amount decimal("10.2") and line_total decimal("8.2")."""
        if self._skip_transactions("transactions_decimal_scale_parity"):
            return
        tgt = self._read_target("curated", "transactions")
        dtypes = dict(tgt.dtypes)
        amount_dtype = dtypes.get("amount")
        line_dtype = dtypes.get("line_total")
        dtypes_ok = amount_dtype == "decimal(10,2)" and line_dtype == "decimal(8,2)"
        over_precision = tgt.where(
            (F.abs(F.col("amount")) >= F.lit(10**8))
            | (F.abs(F.col("line_total")) >= F.lit(10**6))
        ).count()
        ok = dtypes_ok and over_precision == 0
        self.results.append(
            CheckResult(
                "transactions_decimal_scale_parity",
                "PASS" if ok else "FAIL",
                f"curated amount dtype = {amount_dtype} (DML decimal(10,2)), "
                f"line_total dtype = {line_dtype} (DML decimal(8,2)); "
                f"{over_precision} value(s) exceeding the declared precision",
                {
                    "amount_dtype": str(amount_dtype),
                    "line_total_dtype": str(line_dtype),
                    "over_precision_rows": over_precision,
                },
            )
        )

    def check_transactions_row_hash_parity(self):
        """Rebuild the CDC compare columns straight from data/raw, hash them with
        the job's own `with_row_hash`, and prove every curated row_hash matches."""
        if self._skip_transactions("transactions_row_hash_parity"):
            return
        src = self._source_transactions()
        rebuilt = with_row_hash(
            src.select(
                "txn_id",
                F.to_timestamp(F.col("txn_timestamp"), "yyyy-MM-dd HH:mm:ss").alias(
                    "txn_timestamp"
                ),
                "customer_id",
                "txn_type",
                F.when(
                    F.col("merchant_name_is_blank"),
                    F.lit(dml.TXN_MERCHANT_NAME_DEFAULT),
                )
                .otherwise(F.col("merchant_name"))
                .alias("merchant_name"),
                "merchant_category",
                "amount",
                "item_count",
                # Single physical triple per line -> ordinal 0 (0-based, as DML
                # vector indexing is).
                F.lit(0).alias("line_item_ordinal"),
                "sku",
                "quantity",
                "line_total",
                F.lit(None).cast("long").alias("original_txn_id"),
                F.lit(None).cast("string").alias("refund_reason"),
                F.when(F.col("channel_is_blank"), F.lit(dml.TXN_CHANNEL_DEFAULT))
                .otherwise(F.col("channel"))
                .alias("channel"),
            )
        ).select(
            F.col("txn_id").alias("s_txn_id"),
            F.col("line_item_ordinal").alias("s_line_item_ordinal"),
            F.col("row_hash").alias("s_row_hash"),
        )
        tgt = self._read_target("curated", "transactions").select(
            "txn_id", "line_item_ordinal", "row_hash"
        )
        tgt_rows = tgt.count()
        distinct_keys = tgt.select("txn_id", "line_item_ordinal").distinct().count()
        joined = tgt.join(
            rebuilt,
            (F.col("txn_id") == F.col("s_txn_id"))
            & (F.col("line_item_ordinal") == F.col("s_line_item_ordinal")),
            "full_outer",
        )
        mismatches = joined.where(
            ~F.col("row_hash").eqNullSafe(F.col("s_row_hash"))
            | F.col("row_hash").isNull()
        ).count()
        ok = mismatches == 0 and distinct_keys == tgt_rows
        self.results.append(
            CheckResult(
                "transactions_row_hash_parity",
                "PASS" if ok else "FAIL",
                f"{mismatches} row(s) whose row_hash is NULL or diverges from the "
                f"hash rebuilt from data/raw; (txn_id, line_item_ordinal) unique: "
                f"{distinct_keys}/{tgt_rows}. This proves row_hash is a "
                f"deterministic md5 of the '||'-joined non-key columns "
                f"({len(CDC_COMPARE_COLUMNS)} compare columns), reproducing "
                f"CDCProcessor._row_hash semantics — it is not byte-comparable to "
                f"legacy pandas hash values",
                {
                    "mismatches": mismatches,
                    "curated_rows": tgt_rows,
                    "distinct_keys": distinct_keys,
                    "compare_columns": len(CDC_COMPARE_COLUMNS),
                },
            )
        )

    # ------------------------------------------------------------------- driver
    def run(self) -> bool:
        self.check_customers_completeness()
        self.check_orders_completeness()
        self.check_orders_control_total()
        self.check_orders_daily_parity()
        self.check_transactions_channel_parity()
        self.check_transactions_extract_shape()
        self.check_transactions_completeness()
        self.check_transactions_control_total()
        self.check_transactions_channel_value_parity()
        self.check_transactions_merchant_name_default_parity()
        self.check_transactions_line_item_parity()
        self.check_transactions_refund_details_parity()
        self.check_transactions_decimal_scale_parity()
        self.check_transactions_row_hash_parity()
        self.spark.stop()
        return all(r.status != "FAIL" for r in self.results)

    def render(self) -> str:
        lines = [
            f"# Reconciliation Report — namespace `{self.ns}`",
            "",
            "Source (`data/raw/`) -> target (`out/"
            + self.ns
            + "/`) controls proving the",
            "converted PySpark tables reproduce the legacy Ab Initio extract's intent.",
            "FAIL blocks the migration; SKIP means a prerequisite (e.g. the live-converted",
            "transactions pipeline) has not been produced yet.",
            "",
            "| Control | Result | Detail |",
            "|---|---|---|",
        ]
        for r in self.results:
            lines.append(f"| `{r.name}` | {r.status} | {r.detail} |")
        n_fail = sum(1 for r in self.results if r.status == "FAIL")
        n_skip = sum(1 for r in self.results if r.status == "SKIP")
        n_pass = sum(1 for r in self.results if r.status == "PASS")
        lines += ["", f"**{n_pass} passed, {n_fail} failed, {n_skip} skipped.**", ""]
        return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--namespace", "-n", default="dev")
    ap.add_argument("--report", help="optional path to write the markdown report")
    args = ap.parse_args()

    if not (OUT_ROOT / args.namespace).exists():
        print(
            f"WARNING: no output found for namespace '{args.namespace}'. "
            f"Run `make demo-up NS={args.namespace}` first.",
            file=sys.stderr,
        )

    rec = Reconciler(args.namespace)
    ok = rec.run()
    report = rec.render()
    print(report)
    if args.report:
        Path(args.report).write_text(report, encoding="utf-8")
        print(f"(report written to {args.report})")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
