# pipeline/quality_checks.py
#
# Data quality validation for the Retail Product Performance pipeline.
# Checks run after Silver transformations and before any warehouse writes.

import logging
from dataclasses import dataclass, field
from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from config.settings import THRESHOLDS, LOG_LEVEL

logger = logging.getLogger(__name__)
logger.setLevel(LOG_LEVEL)

REQUIRED_COLUMNS = [
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "total_revenue",
    "order_date",
]


@dataclass
class QualityCheckResult:
    check_name: str
    passed: bool
    details: str
    failed_count: int = 0


@dataclass
class QualityReport:
    results: List[QualityCheckResult] = field(default_factory=list)

    def add(self, result: QualityCheckResult):
        self.results.append(result)
        status = "✅ PASS" if result.passed else "❌ FAIL"
        logger.info(f"{status} | {result.check_name} | {result.details}")

    @property
    def all_passed(self) -> bool:
        return all(r.passed for r in self.results)

    def summary(self):
        passed = sum(1 for r in self.results if r.passed)
        total  = len(self.results)
        logger.info(f"\n{'='*50}\nQuality Report: {passed}/{total} checks passed\n{'='*50}")
        for r in self.results:
            logger.info(f"  [{'PASS' if r.passed else 'FAIL'}] {r.check_name}: {r.details}")


def check_schema(df: DataFrame, report: QualityReport) -> None:
    """Check all required columns exist."""
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    report.add(QualityCheckResult(
        check_name="Schema Validation",
        passed=len(missing) == 0,
        details=f"Missing: {missing}" if missing else "All required columns present",
    ))


def check_nulls(df: DataFrame, report: QualityReport) -> None:
    """Check for nulls in critical columns — single aggregation pass."""
    null_exprs = {
        col: F.sum(F.col(col).isNull().cast("integer")).alias(col)
        for col in REQUIRED_COLUMNS if col in df.columns
    }
    null_counts = df.agg(*null_exprs.values()).collect()[0].asDict()
    for col_name, count in null_counts.items():
        report.add(QualityCheckResult(
            check_name=f"Null Check — {col_name}",
            passed=count == 0,
            details=f"{count} nulls found" if count > 0 else "No nulls",
            failed_count=count,
        ))


def check_duplicates(df: DataFrame, report: QualityReport, total: int) -> None:
    """Check for duplicate order_ids."""
    distinct = df.dropDuplicates(["order_id"]).count()
    dupes    = total - distinct
    report.add(QualityCheckResult(
        check_name="Duplicate Order IDs",
        passed=dupes == 0,
        details=f"{dupes} duplicate order_ids found" if dupes > 0 else "No duplicates",
        failed_count=dupes,
    ))


def check_revenue_sanity(df: DataFrame, report: QualityReport, total: int) -> None:
    """
    Validate that total_revenue = quantity * unit_price.
    Small floating point tolerance allowed (< $0.01 difference).
    Also checks revenue and price are within expected bounds.
    """
    # computed revenue mismatch check
    mismatch_count = df.filter(
        F.abs(F.col("total_revenue") - (F.col("quantity") * F.col("unit_price"))) > 0.01
    ).count()
    report.add(QualityCheckResult(
        check_name="Revenue Calculation Sanity",
        passed=mismatch_count == 0,
        details=f"{mismatch_count} records where revenue != qty * price" if mismatch_count > 0 else "Revenue calculations correct",
        failed_count=mismatch_count,
    ))

    # threshold checks — single pass aggregation
    threshold_exprs = []
    for metric, bounds in THRESHOLDS.items():
        if metric not in df.columns:
            continue
        threshold_exprs.append(
            F.sum(
                ((F.col(metric) < bounds["min"]) | (F.col(metric) > bounds["max"])).cast("integer")
            ).alias(metric)
        )

    if threshold_exprs:
        results = df.agg(*threshold_exprs).collect()[0].asDict()
        for metric, out_of_range in results.items():
            bounds = THRESHOLDS[metric]
            pct    = round((out_of_range / total) * 100, 2) if total > 0 else 0
            report.add(QualityCheckResult(
                check_name=f"Threshold Check — {metric}",
                passed=pct <= 1.0,  # stricter than IoT — retail data should be cleaner
                details=f"{out_of_range} records ({pct}%) out of range",
                failed_count=out_of_range,
            ))


def check_referential_integrity(df: DataFrame, report: QualityReport) -> None:
    """Check that all orders have a matching product (no orphaned orders)."""
    orphaned = df.filter(F.col("product_name").isNull()).count()
    report.add(QualityCheckResult(
        check_name="Referential Integrity — product join",
        passed=orphaned == 0,
        details=f"{orphaned} orders with no matching product" if orphaned > 0 else "All orders matched to products",
        failed_count=orphaned,
    ))


def run_quality_checks(df: DataFrame) -> QualityReport:
    """Run full quality check suite — single total count shared across checks."""
    logger.info("Starting retail data quality checks...")
    report = QualityReport()

    total = df.count()  # compute once, share across checks

    check_schema(df, report)
    check_nulls(df, report)
    check_duplicates(df, report, total)
    check_revenue_sanity(df, report, total)
    check_referential_integrity(df, report)

    report.summary()

    if not report.all_passed:
        raise ValueError("Quality checks failed — pipeline halted. Check the report above.")

    logger.info("All quality checks passed.")
    return report
