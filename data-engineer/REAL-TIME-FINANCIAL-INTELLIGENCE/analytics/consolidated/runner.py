#!/usr/bin/env python3
"""
Consolidated Analytics Runner

Reads production Silver Parquet data, applies unified anomaly rules,
and produces reconciled analytics outputs.

Usage:
    python -m analytics.consolidated.runner \
        --input hdfs://localhost:9000/financial-intelligence/million_run/silver/transactions/batch_id=0 \
        --output hdfs://localhost:9000/financial-intelligence/million_run/analytics/consolidated_v1 \
        --checkpoint-dir /tmp/analytics_checkpoint
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

# Import consolidated anomaly rules
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from anomaly_rules import (
    HighValueTransactionRule,
    HighActivityCustomerRule,
    CustomerRelativeHighAmountRule,
    ANOMALY_RULE_CONFIG,
)
from output_safety import (
    _local_path,
    _run_hdfs,
    path_exists,
    prepare_output_paths,
    publish_staging,
)


class AnalyticsRunner:
    """Consolidated analytics runner for financial intelligence."""

    def __init__(
        self,
        input_path: str,
        output_base: str,
        spark: Optional[SparkSession] = None,
    ):
        self.input_path = input_path
        self.output_base = output_base
        self.spark = spark
        self._owns_spark = spark is None
        self.df = None

    def __enter__(self):
        if self._owns_spark:
            self.spark = (
                SparkSession.builder
                .appName("FinancialIntelligenceConsolidatedAnalytics")
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .getOrCreate()
            )
            self.spark.sparkContext.setLogLevel("WARN")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._owns_spark and self.spark:
            self.spark.stop()

    def load_data(self):
        """Load Silver transaction data."""
        self.df = self.spark.read.parquet(self.input_path)
        return self

    def validate_data(self) -> dict:
        """Validate input data quality and return metrics."""
        if self.df is None:
            self.load_data()

        total = self.df.count()
        distinct_event = self.df.select("event_id").distinct().count()
        distinct_txn = self.df.select("transaction_id").distinct().count()

        metrics = {
            "total_records": total,
            "distinct_event_ids": distinct_event,
            "distinct_transaction_ids": distinct_txn,
            "duplicate_event_ids": total - distinct_event,
            "duplicate_transaction_ids": total - distinct_txn,
        }

        print("\n=== DATA VALIDATION ===")
        for k, v in metrics.items():
            print(f"  {k}: {v}")

        return metrics

    def calculate_financial_aggregates(self) -> dict:
        """Calculate core financial aggregates."""
        if self.df is None:
            self.load_data()

        df = self.df

        # Total aggregates
        total = df.agg(
            F.count("*").alias("total_transactions"),
            F.countDistinct("event_id").alias("distinct_event_ids"),
            F.countDistinct("transaction_id").alias("distinct_transaction_ids"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("average_amount"),
            F.round(F.min("amount"), 2).alias("minimum_amount"),
            F.round(F.max("amount"), 2).alias("maximum_amount"),
        ).first()

        # Transaction type breakdown
        type_breakdown = (
            df.groupBy("transaction_type")
            .agg(
                F.count("*").alias("count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
                F.round(F.avg("amount"), 2).alias("average_amount"),
            )
            .collect()
        )

        type_metrics = {}
        for row in type_breakdown:
            type_metrics[row["transaction_type"]] = {
                "count": row["count"],
                "total_amount": float(row["total_amount"]),
                "average_amount": float(row["average_amount"]),
            }

        # City breakdown (top 10 by volume)
        city_breakdown = (
            df.groupBy("city")
            .agg(
                F.count("*").alias("count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
                F.round(F.avg("amount"), 2).alias("average_amount"),
            )
            .orderBy(F.desc("count"))
            .limit(10)
            .collect()
        )

        city_metrics = []
        for row in city_breakdown:
            city_metrics.append({
                "city": row["city"],
                "count": row["count"],
                "total_amount": float(row["total_amount"]),
                "average_amount": float(row["average_amount"]),
            })

        # Merchant category breakdown
        category_breakdown = (
            df.groupBy("merchant_category")
            .agg(
                F.count("*").alias("count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
                F.round(F.avg("amount"), 2).alias("average_amount"),
            )
            .orderBy(F.desc("total_amount"))
            .collect()
        )

        category_metrics = []
        for row in category_breakdown:
            category_metrics.append({
                "category": row["merchant_category"],
                "count": row["count"],
                "total_amount": float(row["total_amount"]),
                "average_amount": float(row["average_amount"]),
            })

        # Channel breakdown
        channel_breakdown = (
            df.groupBy("channel")
            .agg(
                F.count("*").alias("count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
            )
            .orderBy(F.desc("count"))
            .collect()
        )

        channel_metrics = []
        for row in channel_breakdown:
            channel_metrics.append({
                "channel": row["channel"],
                "count": row["count"],
                "total_amount": float(row["total_amount"]),
            })

        # Customer-level activity
        customer_activity = (
            df.groupBy("customer_id")
            .agg(
                F.count("*").alias("transaction_count"),
                F.round(F.sum("amount"), 2).alias("total_amount"),
            )
        )

        customer_stats = customer_activity.agg(
            F.count("*").alias("unique_customers"),
            F.round(F.avg("transaction_count"), 2).alias("avg_transactions_per_customer"),
            F.min("transaction_count").alias("min_transactions"),
            F.max("transaction_count").alias("max_transactions"),
            F.expr("percentile_approx(transaction_count, 0.50)").alias("median_transactions"),
            F.expr("percentile_approx(transaction_count, 0.90)").alias("p90_transactions"),
            F.expr("percentile_approx(transaction_count, 0.95)").alias("p95_transactions"),
            F.expr("percentile_approx(transaction_count, 0.99)").alias("p99_transactions"),
        ).first()

        aggregates = {
            "total_transactions": total["total_transactions"],
            "distinct_event_ids": total["distinct_event_ids"],
            "distinct_transaction_ids": total["distinct_transaction_ids"],
            "total_amount": float(total["total_amount"]),
            "average_amount": float(total["average_amount"]),
            "minimum_amount": float(total["minimum_amount"]),
            "maximum_amount": float(total["maximum_amount"]),
            "transaction_types": type_metrics,
            "cities": city_metrics,
            "merchant_categories": category_metrics,
            "channels": channel_metrics,
            "customer_activity": {
                "unique_customers": customer_stats["unique_customers"],
                "avg_transactions_per_customer": float(customer_stats["avg_transactions_per_customer"]),
                "min_transactions": customer_stats["min_transactions"],
                "max_transactions": customer_stats["max_transactions"],
                "median_transactions": customer_stats["median_transactions"],
                "p90_transactions": customer_stats["p90_transactions"],
                "p95_transactions": customer_stats["p95_transactions"],
                "p99_transactions": customer_stats["p99_transactions"],
            },
        }

        print("\n=== FINANCIAL AGGREGATES ===")
        print(f"  Total transactions: {aggregates['total_transactions']:,}")
        print(f"  Distinct event IDs: {aggregates['distinct_event_ids']:,}")
        print(f"  Distinct transaction IDs: {aggregates['distinct_transaction_ids']:,}")
        print(f"  Total amount: ₹{aggregates['total_amount']:,.2f}")
        print(f"  Average amount: ₹{aggregates['average_amount']:,.2f}")
        print(f"  Min amount: ₹{aggregates['minimum_amount']:,.2f}")
        print(f"  Max amount: ₹{aggregates['maximum_amount']:,.2f}")
        print(f"  Transaction types: {aggregates['transaction_types']}")

        return aggregates

    def run_anomaly_detection(self) -> dict:
        """Run all three anomaly detection rules and return results."""
        if self.df is None:
            self.load_data()

        df = self.df

        # Rule 1: High-Value Transactions
        hv_rule = HighValueTransactionRule()
        high_value_df = (
            df.filter(F.col("amount") >= hv_rule.AMOUNT_THRESHOLD)
            .withColumn("anomaly_rule", F.lit(hv_rule.name))
            .withColumn("anomaly_severity", F.lit("HIGH"))
            .withColumn("detection_timestamp", F.current_timestamp())
            .select(
                "transaction_id",
                "event_id",
                "customer_id",
                "amount",
                "currency",
                "merchant_category",
                "city",
                "channel",
                "device_id",
                "transaction_type",
                "event_time",
                "anomaly_rule",
                "anomaly_severity",
                "detection_timestamp",
            )
        )

        # Rule 2: High-Activity Customers
        ha_rule = HighActivityCustomerRule()
        customer_counts = (
            df.groupBy("customer_id")
            .agg(F.count("*").alias("transaction_count"))
        )
        high_activity_customers = customer_counts.filter(
            F.col("transaction_count") >= ha_rule.COUNT_THRESHOLD
        )

        high_activity_df = (
            df.join(high_activity_customers, on="customer_id", how="inner")
            .withColumn("anomaly_rule", F.lit(ha_rule.name))
            .withColumn("anomaly_severity", F.lit("MEDIUM"))
            .withColumn("detection_timestamp", F.current_timestamp())
            .select(
                "transaction_id",
                "event_id",
                "customer_id",
                "amount",
                "currency",
                "merchant_category",
                "city",
                "channel",
                "device_id",
                "transaction_type",
                "event_time",
                "anomaly_rule",
                "anomaly_severity",
                "detection_timestamp",
            )
        )

        # Rule 3: Customer-Relative High Amounts
        cr_rule = CustomerRelativeHighAmountRule()
        customer_stats = (
            df.groupBy("customer_id")
            .agg(
                F.count("*").alias("customer_transaction_count"),
                F.avg("amount").alias("customer_average_amount"),
                F.stddev_pop("amount").alias("customer_amount_stddev"),
            )
        )

        customer_relative_df = (
            df.join(customer_stats, on="customer_id", how="inner")
            .filter(
                (F.col("customer_transaction_count") >= cr_rule.MIN_HISTORY)
                & (F.col("customer_amount_stddev") > 0)
                & (
                    F.col("amount")
                    > (
                        F.col("customer_average_amount")
                        + cr_rule.STDDEV_MULTIPLIER * F.col("customer_amount_stddev")
                    )
                )
            )
            .withColumn("anomaly_rule", F.lit(cr_rule.name))
            .withColumn("anomaly_severity", F.lit("MEDIUM"))
            .withColumn("detection_timestamp", F.current_timestamp())
            .select(
                "transaction_id",
                "event_id",
                "customer_id",
                "amount",
                "currency",
                "merchant_category",
                "city",
                "channel",
                "device_id",
                "transaction_type",
                "event_time",
                "customer_average_amount",
                "customer_amount_stddev",
                "customer_transaction_count",
                "anomaly_rule",
                "anomaly_severity",
                "detection_timestamp",
            )
        )

        # Counts
        hv_count = high_value_df.count()
        ha_count = high_activity_df.count()
        cr_count = customer_relative_df.count()

        print("\n=== ANOMALY DETECTION SUMMARY ===")
        print(f"  {hv_rule.name}: {hv_count:,} transactions")
        print(f"  {ha_rule.name}: {ha_count:,} transactions")
        print(f"  {cr_rule.name}: {cr_count:,} transactions")
        print(f"  Total flagged: {hv_count + ha_count + cr_count:,} transactions")

        # Union all anomalies (preserving all rule matches)
        all_anomalies = (
            high_value_df.unionByName(high_activity_df, allowMissingColumns=True)
            .unionByName(customer_relative_df, allowMissingColumns=True)
        )

        return {
            "high_value_transactions": hv_count,
            "high_activity_customers": ha_count,
            "customer_relative_high_amounts": cr_count,
            "total_flagged": hv_count + ha_count + cr_count,
            "anomalies_df": all_anomalies,
            "high_value_df": high_value_df,
            "high_activity_df": high_activity_df,
            "customer_relative_df": customer_relative_df,
        }

    def write_outputs(self, aggregates: dict, anomaly_results: dict):
        """Write and verify analytics outputs in staging before publication."""
        output_json = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "source": self.input_path,
            "rules_config": ANOMALY_RULE_CONFIG,
            "aggregates": aggregates,
            "anomalies": {
                "high_value_transactions": anomaly_results["high_value_transactions"],
                "high_activity_customers": anomaly_results["high_activity_customers"],
                "customer_relative_high_amounts": anomaly_results["customer_relative_high_amounts"],
                "total_flagged": anomaly_results["total_flagged"],
            },
        }

        # Refuse an existing final path and reserve a unique sibling staging path.
        staging_path = prepare_output_paths(self.output_base)
        is_hdfs = staging_path.startswith("hdfs://")

        if is_hdfs:
            parent = staging_path.rsplit("/", 1)[0]
            result = _run_hdfs(["-mkdir", "-p", parent])
            if result.returncode != 0:
                raise RuntimeError(
                    f"Could not prepare HDFS output parent: "
                    f"{result.stderr.strip() or result.stdout.strip()}"
                )

            result = _run_hdfs(["-mkdir", staging_path])
            if result.returncode != 0:
                raise RuntimeError(
                    f"Could not create HDFS staging directory: "
                    f"{result.stderr.strip() or result.stdout.strip()}"
                )
        else:
            local_staging = _local_path(staging_path)
            os.makedirs(os.path.dirname(os.path.abspath(local_staging)), exist_ok=True)
            os.mkdir(local_staging)

        summary_path = f"{staging_path.rstrip('/')}/analytics_summary.json"

        # Write the summary without an overwrite option.
        if is_hdfs:
            import tempfile

            tmp_path = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", suffix=".json", delete=False, encoding="utf-8"
                ) as tmp:
                    json.dump(output_json, tmp, indent=2, allow_nan=False)
                    tmp_path = tmp.name

                result = _run_hdfs(["-put", tmp_path, summary_path])
                if result.returncode != 0:
                    raise RuntimeError(
                        f"Could not write staged summary JSON: "
                        f"{result.stderr.strip() or result.stdout.strip()}"
                    )
            finally:
                if tmp_path and os.path.exists(tmp_path):
                    os.unlink(tmp_path)
        else:
            with open(_local_path(summary_path), "x", encoding="utf-8") as f:
                json.dump(output_json, f, indent=2, allow_nan=False)

        # Confirm the summary exists and is valid JSON before writing Parquet.
        if not path_exists(summary_path):
            raise RuntimeError(f"Staged summary JSON is missing: {summary_path}")

        if is_hdfs:
            result = _run_hdfs(["-cat", summary_path])
            if result.returncode != 0:
                raise RuntimeError(
                    f"Could not read staged summary JSON: "
                    f"{result.stderr.strip() or result.stdout.strip()}"
                )
            json.loads(result.stdout)
        else:
            with open(_local_path(summary_path), encoding="utf-8") as f:
                json.load(f)

        # Each Parquet dataset is written once; errorifexists prevents replacement.
        datasets = {
            "high_value_transactions": anomaly_results["high_value_df"],
            "high_activity_customers": anomaly_results["high_activity_df"],
            "customer_relative_high_amounts": anomaly_results["customer_relative_df"],
            "all_anomalies": anomaly_results["anomalies_df"],
        }

        for name, dataframe in datasets.items():
            dataset_path = f"{staging_path.rstrip('/')}/anomalies/{name}"

            dataframe.write.mode("errorifexists").parquet(dataset_path)

            if not path_exists(dataset_path):
                raise RuntimeError(f"Staged Parquet output is missing: {dataset_path}")

            expected_count = dataframe.count()
            actual_count = self.spark.read.parquet(dataset_path).count()

            if actual_count != expected_count:
                raise RuntimeError(
                    f"Parquet row-count mismatch for {name}: "
                    f"expected={expected_count}, actual={actual_count}"
                )

        # Final publication occurs only after every staged artifact is verified.
        publish_staging(staging_path, self.output_base, spark=self.spark)

        print(f"Published verified analytics output: {self.output_base}")
        print(f"Summary JSON: {self.output_base}/analytics_summary.json")
        print(f"Anomaly Parquet datasets: {self.output_base}/anomalies/")


    def run(self, write_outputs: bool = True) -> dict:
        """Execute the complete analytics pipeline.

        Args:
            write_outputs: If False, compute aggregates and anomaly counts but
                skip writing summary JSON and Parquet outputs. Useful for
                validation runs where output paths must remain untouched.
        """
        print(f"\n=== CONSOLIDATED ANALYTICS RUNNER ===")
        print(f"Input:  {self.input_path}")
        print(f"Output: {self.output_base}")

        self.load_data()
        validation = self.validate_data()
        aggregates = self.calculate_financial_aggregates()
        anomalies = self.run_anomaly_detection()
        if write_outputs:
            self.write_outputs(aggregates, anomalies)

        return {
            "validation": validation,
            "aggregates": aggregates,
            "anomalies": {
                "high_value_transactions": anomalies["high_value_transactions"],
                "high_activity_customers": anomalies["high_activity_customers"],
                "customer_relative_high_amounts": anomalies["customer_relative_high_amounts"],
                "total_flagged": anomalies["total_flagged"],
            },
        }


def main():
    parser = argparse.ArgumentParser(
        description="Run consolidated financial intelligence analytics"
    )
    parser.add_argument(
        "--input",
        default="hdfs://localhost:9000/financial-intelligence/million_run/silver/transactions/batch_id=0",
        help="Input Silver Parquet path",
    )
    parser.add_argument(
        "--output",
        default="hdfs://localhost:9000/financial-intelligence/million_run/analytics/consolidated_v1",
        help="Output base path (local directory or hdfs:// URI)",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Only validate input data, skip full analytics",
    )
    parser.add_argument(
        "--no-write",
        action="store_true",
        help="Compute aggregates and anomaly counts but skip writing outputs",
    )

    args = parser.parse_args()

    if args.no_write and args.validate_only:
        parser.error("--no-write and --validate-only are mutually exclusive")

    with AnalyticsRunner(args.input, args.output) as runner:
        if args.validate_only:
            runner.load_data()
            runner.validate_data()
        else:
            runner.run(write_outputs=not args.no_write)


if __name__ == "__main__":
    main()
