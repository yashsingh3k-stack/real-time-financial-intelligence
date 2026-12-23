#!/usr/bin/env python3
"""
Hardened Spark Structured Streaming Transaction Processor
- Schema validation with externalized schema
- Data quality checks and quarantine
- Bronze/Silver/Quarantine separation
- Checkpoint-based recovery
- Graceful shutdown handling
- Structured logging and metrics
- Safe no-overwrite batch publication via unique staging + commit markers

NOTE: The streaming query itself is NOT idempotent. The checkpoint records
offset progress, so a restart resumes from the last committed offset rather
than reprocessing the same records. Each micro-batch is instead made
idempotent at the storage layer: every batch writes to a unique staging
directory and is published atomically only after all layers are verified,
guarded by a commit marker that lets restarts skip already-committed batches.
"""

import json
import logging
import os
import signal
import sys
import posixpath
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, when, concat_ws, lit, length, current_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

# Reuse consolidated output-safety helpers so HDFS path validation, unique
# staging and no-overwrite publication live in one place. The helper module
# lives under analytics/consolidated, so add that directory to sys.path first.
sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent / "analytics" / "consolidated"),
)
from output_safety import (
    _is_hdfs,
    _local_path,
    _run_hdfs,
    path_exists,
    prepare_output_paths,
    publish_staging,
)

# Kafka connector jars (Spark 3.5.x) — required for Structured Streaming Kafka source
KAFKA_JARS = [
    "/home/yash/.ivy2/cache/org.apache.spark/spark-sql-kafka-0-10_2.12/jars/spark-sql-kafka-0-10_2.12-3.5.6.jar",
    "/home/yash/.ivy2/jars/org.apache.spark_spark-token-provider-kafka-0-10_2.12-3.5.6.jar",
    "/home/yash/.ivy2/cache/org.apache.kafka/kafka-clients/jars/kafka-clients-3.4.1.jar",
    "/home/yash/.ivy2/cache/org.apache.commons/commons-pool2/jars/commons-pool2-2.11.1.jar",
    "/home/yash/.ivy2/cache/org.lz4/lz4-java/jars/lz4-java-1.8.0.jar",
    "/home/yash/.ivy2/cache/org.slf4j/slf4j-api/jars/slf4j-api-2.0.7.jar",
]
KAFKA_JAR_PATH = ",".join(KAFKA_JARS)

# Configuration
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "transactions-million"
HDFS_BASE = "hdfs://localhost:9000/financial-intelligence/million_run"
CHECKPOINT = f"{HDFS_BASE}/checkpoints/transactions"
PRODUCTION_BASE = HDFS_BASE

# Externalized schema (matches schemas/transaction_schema.json)
SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("transaction_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("event_time", StringType(), False),
    StructField("ingested_at", StringType(), False),
    StructField("amount", DoubleType(), False),
    StructField("currency", StringType(), False),
    StructField("merchant_category", StringType(), False),
    StructField("city", StringType(), False),
    StructField("channel", StringType(), False),
    StructField("device_id", StringType(), False),
    StructField("transaction_type", StringType(), False),
])

# Valid values
VALID_CURRENCIES = ["INR"]
VALID_CATEGORIES = ["groceries", "electronics", "fuel", "travel", "restaurants"]
VALID_CITIES = ["Bengaluru", "Mumbai", "Delhi", "Pune", "Hyderabad"]
VALID_CHANNELS = ["mobile", "web", "pos"]
VALID_TYPES = ["purchase", "refund"]
AMOUNT_MIN = 100.0
AMOUNT_MAX = 50000.0

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger("TransactionStream")

# Commit-marker directory base. A marker is published only after every layer of
# a batch has been written and verified; its presence means the batch is
# durable and may be skipped on restart. Derived from HDFS_BASE at call time so
# that test overrides of HDFS_BASE propagate to marker paths.
COMMITS_BASE = f"{HDFS_BASE}/commits"

# Isolated test namespace. The test harness requires every test path to live
# strictly beneath this boundary.
TEST_NAMESPACE = "hdfs://localhost:9000/financial-intelligence/testing"


def _split_uri(uri: str):
    """
    Split a URI into (scheme, authority, port, path) or raise ValueError.

    Rejects query strings and fragments, empty schemes, missing authorities
    and missing ports so that malformed or spoofed URIs cannot bypass the
    namespace boundary check.
    """
    parsed = urlparse(uri)
    if not parsed.scheme:
        raise ValueError(f"URI {uri!r} has no scheme")
    if parsed.query or parsed.fragment:
        raise ValueError(
            f"URI {uri!r} must not contain a query string or fragment"
        )
    if not parsed.netloc:
        raise ValueError(f"URI {uri!r} has no authority (host[:port])")

    host = parsed.hostname
    port = parsed.port
    if host is None or port is None:
        raise ValueError(
            f"URI {uri!r} has an unparseable authority: {parsed.netloc!r}"
        )

    path = parsed.path
    if not path.startswith("/"):
        raise ValueError(f"URI {uri!r} path must be absolute")

    return parsed.scheme, parsed.netloc, port, path


def _strict_descendant(child: str, parent: str) -> bool:
    """Return True only if child is a strict descendant of parent.

    Uses normalized path comparison so that e.g. ``.../testing`` is NOT
    treated as a descendant of ``.../testing-other``, and ``.../testing/1``
    IS a descendant of ``.../testing``.

    For HDFS URIs the scheme, authority (host and port) and path are all
    validated; query strings and fragments are rejected.
    """
    if _is_hdfs(child) != _is_hdfs(parent):
        return False

    if _is_hdfs(child):
        try:
            child_scheme, child_authority, child_port, child_path = _split_uri(child)
            parent_scheme, parent_authority, parent_port, parent_path = _split_uri(parent)
        except ValueError:
            return False

        if (
            child_scheme != parent_scheme
            or child_authority != parent_authority
            or child_port != parent_port
        ):
            return False

        child_norm = posixpath.normpath(child_path)
        parent_norm = posixpath.normpath(parent_path)
    else:
        child_norm = os.path.normpath(os.path.abspath(_local_path(child)))
        parent_norm = os.path.normpath(os.path.abspath(_local_path(parent)))

    if child_norm == parent_norm:
        return False

    prefix = parent_norm.rstrip("/") + "/"
    return child_norm.startswith(prefix)


def _batch_marker_path(batch_id: int) -> str:
    """Return the commit-marker directory path for a batch.

    Derived from HDFS_BASE at call time so test overrides of HDFS_BASE
    propagate to marker paths.
    """
    return f"{HDFS_BASE}/commits/batch_id={batch_id}"


def _batch_committed(batch_id: int) -> bool:
    """Return True only if the commit marker for this batch already exists."""
    return path_exists(_batch_marker_path(batch_id))


def _validate_commit_marker(batch_id: int) -> dict:
    """
    Parse and validate an existing commit marker for a batch.

    Fails closed if the marker is missing, malformed, does not match the
    requested batch ID, or does not confirm that all three published layers
    exist. Never silently skips an inconsistent committed batch.
    """
    marker_path = _batch_marker_path(batch_id)
    if not path_exists(marker_path):
        raise RuntimeError(
            f"Commit marker is missing for batch {batch_id}: {marker_path}"
        )

    manifest_path = f"{marker_path.rstrip('/')}/manifest.json"
    if not path_exists(manifest_path):
        raise RuntimeError(
            f"Commit marker manifest is missing for batch {batch_id}: {manifest_path}"
        )

    if _is_hdfs(manifest_path):
        result = _run_hdfs(["-cat", manifest_path])
        if result.returncode != 0:
            raise RuntimeError(
                f"Could not read commit marker manifest for batch {batch_id}: "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
        raw = result.stdout
    else:
        with open(_local_path(manifest_path), encoding="utf-8") as f:
            raw = f.read()

    try:
        manifest = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"Commit marker manifest for batch {batch_id} is malformed: {exc}"
        ) from exc

    if not isinstance(manifest, dict):
        raise RuntimeError(
            f"Commit marker manifest for batch {batch_id} is not a JSON object"
        )

    marker_batch_id = manifest.get("batch_id")
    if marker_batch_id != batch_id:
        raise RuntimeError(
            f"Commit marker batch_id mismatch for batch {batch_id}: "
            f"marker says {marker_batch_id!r}"
        )

    published_paths = manifest.get("published_paths")
    if not isinstance(published_paths, dict):
        raise RuntimeError(
            f"Commit marker manifest for batch {batch_id} has no published_paths"
        )

    expected_layers = {"bronze", "silver", "quarantine"}
    if set(published_paths.keys()) != expected_layers:
        raise RuntimeError(
            f"Commit marker manifest for batch {batch_id} is missing layers: "
            f"expected {sorted(expected_layers)}, got {sorted(published_paths.keys())}"
        )

    expected_paths = {
        "bronze": f"{HDFS_BASE}/bronze/transactions/batch_id={batch_id}",
        "silver": f"{HDFS_BASE}/silver/transactions/batch_id={batch_id}",
        "quarantine": f"{HDFS_BASE}/quarantine/transactions/batch_id={batch_id}",
    }

    for layer, expected_path in expected_paths.items():
        actual_path = published_paths[layer]
        if not isinstance(actual_path, str) or actual_path != expected_path:
            raise RuntimeError(
                f"Commit marker path mismatch for {layer} in batch {batch_id}: "
                f"expected={expected_path!r}, got={actual_path!r}"
            )

    missing = [
        path for path in published_paths.values()
        if not path_exists(path)
    ]
    if missing:
        raise RuntimeError(
            f"Commit marker for batch {batch_id} references missing published "
            f"layers: {missing}"
        )

    return manifest


def _write_commit_marker(batch_id: int, manifest: dict, spark):
    """
    Write and publish a commit marker for a successfully committed batch.

    The marker staging directory is created first (hdfs dfs -mkdir for HDFS,
    os.mkdir for local), then manifest.json is written into it, then the
    staging directory is published with no-overwrite semantics. If publication
    fails the marker is never created, so a later restart cannot mistake the
    batch for committed. The Spark session is required for safe HDFS
    publication.

    The marker is the logical commit boundary. The individual layer renames
    that precede it are NOT atomic as a group; only the marker's presence makes
    the batch durable as a whole.
    """
    marker_final = _batch_marker_path(batch_id)
    # Unique per attempt: a failed publication leaves a distinct leftover
    # staging directory, so retries never collide with a previous attempt's.
    marker_staging = prepare_output_paths(
        marker_final, run_id=f"attempt-{uuid.uuid4().hex}"
    )
    is_hdfs = _is_hdfs(marker_staging)

    # Prepare the parent (idempotent), then create the staging directory
    # itself. The staging dir must be empty and must not already exist: a
    # unique attempt ID prevents normal collisions, but a leftover from a
    # prior failed attempt must not be silently reused.
    parent = marker_staging.rsplit("/", 1)[0]
    if is_hdfs:
        result = _run_hdfs(["-mkdir", "-p", parent])
        if result.returncode != 0:
            raise RuntimeError(
                f"Could not prepare commit-marker parent: "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
        result = _run_hdfs(["-mkdir", marker_staging])
        if result.returncode != 0:
            raise RuntimeError(
                f"Could not create commit-marker staging directory: "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
    else:
        local_parent = _local_path(parent)
        os.makedirs(local_parent, exist_ok=True)
        os.mkdir(_local_path(marker_staging))

    manifest_path = f"{marker_staging.rstrip('/')}/manifest.json"
    if is_hdfs:
        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".json", delete=False, encoding="utf-8"
            ) as tmp:
                json.dump(manifest, tmp, indent=2, allow_nan=False)
                tmp_path = tmp.name

            result = _run_hdfs(["-put", tmp_path, manifest_path])
            if result.returncode != 0:
                raise RuntimeError(
                    f"Could not write staged commit marker: "
                    f"{result.stderr.strip() or result.stdout.strip()}"
                )
        finally:
            if tmp_path and os.path.exists(tmp_path):
                os.unlink(tmp_path)
    else:
        with open(_local_path(manifest_path), "x", encoding="utf-8") as f:
            json.dump(manifest, f, indent=2, allow_nan=False)

    if not path_exists(manifest_path):
        raise RuntimeError(f"Staged commit marker is missing: {manifest_path}")

    publish_staging(marker_staging, marker_final, spark=spark)
    logger.info(f"Commit marker published for batch {batch_id}")


def get_silver_columns(all_columns):
    """
    Return Silver layer columns by excluding internal/processing columns.

    Excludes: 'record' (raw JSON struct), 'error_reason' (validation),
    'batch_id' (encoded in Hive partition path, not physical column).
    """
    excluded = {"record", "error_reason", "batch_id"}
    return [c for c in all_columns if c not in excluded]


def _init_optional_monitor():
    """Opt-in Phase 7 monitoring hook.

    Returns None when no MONITORING_* env var is configured so default imports
    and existing unit/isolation tests do not pull in extra modules or threads.
    """
    enabled_flag = os.environ.get("MONITORING_ENABLED", "").lower() in {"1", "true", "yes"}
    metrics_dir = os.environ.get("MONITORING_METRICS_DIR")
    prom_path = os.environ.get("MONITORING_PROM_PATH")
    json_path = os.environ.get("MONITORING_JSON_PATH")
    port_raw = os.environ.get("MONITORING_METRICS_PORT")
    json_logs = os.environ.get("MONITORING_JSON_LOGS", "").lower() in {"1", "true", "yes"}

    if not any([enabled_flag, metrics_dir, prom_path, json_path, port_raw, json_logs]):
        return None

    repo_root = str(Path(__file__).resolve().parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)

    from monitoring.metrics import PipelineMetrics
    from monitoring.structured_log import configure_logging

    if json_logs:
        configure_logging(json_format=True, component="transaction_stream")

    if metrics_dir:
        base = Path(metrics_dir)
        prom_path = prom_path or str(base / "metrics.prom")
        json_path = json_path or str(base / "metrics.json")

    http_server = None
    if port_raw:
        from monitoring.metrics_server import MetricsHTTPServer

        port = int(port_raw)
        host = os.environ.get("MONITORING_METRICS_HOST", "127.0.0.1")
        monitor = PipelineMetrics(prom_path=prom_path, json_path=json_path)
        http_server = MetricsHTTPServer(host=host, port=port, registry=monitor.registry)
        bound = http_server.start()
        monitor._http_server = http_server
        logger.info("Monitoring HTTP endpoint started on http://%s:%d/metrics", host, bound)
        return monitor

    return PipelineMetrics(prom_path=prom_path, json_path=json_path)


def _notify_monitor(monitor, method: str, *args, **kwargs):
    """Call a monitoring method best-effort so telemetry never breaks streaming."""
    if monitor is None:
        return
    try:
        getattr(monitor, method)(*args, **kwargs)
    except Exception as mon_err:
        logger.warning("Monitoring hook '%s' failed: %s", method, mon_err)


class TransactionStreamProcessor:
    def __init__(self):
        self.spark = None
        self.query = None
        self.running = True
        self.batch_stats = {"total": 0, "valid": 0, "invalid": 0, "errors": 0}
        self._monitor = _init_optional_monitor()

        # Signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.running = False
        if self.query:
            self.query.stop()

    def _create_spark_session(self) -> SparkSession:
        """Create Spark session with optimized settings."""
        return (
            SparkSession.builder
            .appName("FinancialIntelligenceTransactionStream")
            .config("spark.sql.streaming.checkpointLocation", CHECKPOINT)
            .config("spark.sql.streaming.schemaInference", "false")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.driver.extraClassPath", KAFKA_JAR_PATH)
            .config("spark.executor.extraClassPath", KAFKA_JAR_PATH)
            .getOrCreate()
        )

    def _create_kafka_stream(self):
        """Create Kafka streaming DataFrame."""
        return (
            self.spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .load()
            .select(
                col("value").cast("string").alias("raw_value"),
                col("topic"),
                col("partition"),
                col("offset"),
                col("timestamp").alias("kafka_timestamp"),
            )
        )

    def _build_validation_conditions(self):
        """Build validation conditions for data quality checks."""
        return [
            when(
                col("event_id").isNull() | (length(col("event_id")) == 0),
                lit("missing event_id")
            ),
            when(
                col("transaction_id").isNull() | (length(col("transaction_id")) == 0),
                lit("missing transaction_id")
            ),
            when(
                col("customer_id").isNull() | (length(col("customer_id")) == 0),
                lit("missing customer_id")
            ),
            when(col("event_time").isNull(), lit("invalid event_time")),
            when(col("ingested_at").isNull(), lit("invalid ingested_at")),
            when(col("amount").isNull(), lit("missing amount")),
            when(col("amount") < AMOUNT_MIN, lit("amount below minimum")),
            when(col("amount") > AMOUNT_MAX, lit("amount above maximum")),
            when(~col("currency").isin(VALID_CURRENCIES), lit("invalid currency")),
            when(~col("merchant_category").isin(VALID_CATEGORIES), lit("invalid merchant_category")),
            when(~col("city").isin(VALID_CITIES), lit("invalid city")),
            when(~col("channel").isin(VALID_CHANNELS), lit("invalid channel")),
            when(~col("transaction_type").isin(VALID_TYPES), lit("invalid transaction_type")),
        ]

    def _write_batch(self, batch_df, batch_id: int):
        """Process a single micro-batch with full validation and separation.

        Each batch is written to a unique staging directory and published
        only after bronze, silver, quarantine and the commit marker are all
        verified. The three layer renames are NOT atomic as a group; the
        commit marker is the logical commit boundary. Batch statistics are
        updated only after a successful commit, so a failed or partial
        publication is never counted.

        Recovery policy: a valid commit marker means the batch is durable and
        is skipped. If any final layer exists WITHOUT a marker, the batch is a
        partial publication and is treated as unrecoverable in this code
        path: it is preserved as-is and the run fails closed. No automatic
        recovery is attempted.
        """
        if not self.running:
            return

        batch_start = time.time()
        batch_path = f"batch_id={batch_id}"

        # Final published locations for the three layers.
        final_paths = {
            "bronze": f"{HDFS_BASE}/bronze/transactions/{batch_path}",
            "silver": f"{HDFS_BASE}/silver/transactions/{batch_path}",
            "quarantine": f"{HDFS_BASE}/quarantine/transactions/{batch_path}",
        }

        if _batch_committed(batch_id):
            # Validate the marker and confirm all published layers exist before
            # skipping. A malformed marker or a missing layer fails closed.
            _validate_commit_marker(batch_id)
            logger.info(
                f"Batch {batch_id}: valid commit marker present, skipping already-committed batch"
            )
            _notify_monitor(getattr(self, "_monitor", None), "record_batch_skipped", batch_id)
            _notify_monitor(getattr(self, "_monitor", None), "flush")
            return

        any_final_exists = any(path_exists(p) for p in final_paths.values())
        if any_final_exists:
            existing = [p for p in final_paths.values() if path_exists(p)]
            raise RuntimeError(
                f"Refusing to process batch {batch_id}: final output layer exists "
                f"without a commit marker (partial publication). Existing paths: "
                f"{existing}. Manual intervention required."
            )

        # Reserve a unique sibling staging path for every layer. Spark writes
        # directly into this path, so it must be nonexistent before the write.
        staging_paths = {
            name: prepare_output_paths(path, run_id=f"attempt-{uuid.uuid4().hex}-{name}")
            for name, path in final_paths.items()
        }
        is_hdfs = _is_hdfs(staging_paths["bronze"])

        # Prepare parents only. The staging directories themselves must stay
        # nonexistent so Spark's errorifexists write cannot collide with a
        # pre-existing directory.
        for staging in staging_paths.values():
            if is_hdfs:
                parent = staging.rsplit("/", 1)[0]
                result = _run_hdfs(["-mkdir", "-p", parent])
                if result.returncode != 0:
                    raise RuntimeError(
                        f"Could not prepare staging parent: "
                        f"{result.stderr.strip() or result.stdout.strip()}"
                    )
            else:
                local_staging = _local_path(staging)
                os.makedirs(os.path.dirname(os.path.abspath(local_staging)), exist_ok=True)

        # Parse JSON with schema
        records = batch_df.withColumn(
            "record", from_json(col("raw_value"), SCHEMA)
        )

        # Flatten record fields
        for field in SCHEMA.fieldNames():
            records = records.withColumn(field, col(f"record.{field}"))

        # Convert timestamps
        records = (
            records
            .withColumn("event_time", to_timestamp("event_time"))
            .withColumn("ingested_at", to_timestamp("ingested_at"))
        )

        # Build validation
        conditions = self._build_validation_conditions()
        records = records.withColumn(
            "error_reason", concat_ws("; ", *conditions)
        )

        # Add processing metadata
        records = records.withColumn("processed_at", current_timestamp())
        records = records.withColumn("batch_id", lit(batch_id))

        # Separate valid and invalid
        valid_batch = records.filter(col("error_reason") == "")
        invalid_batch = records.filter(col("error_reason") != "")

        # Count before writing
        total_count = records.count()
        valid_count = valid_batch.count()
        invalid_count = invalid_batch.count()

        # Write Bronze (raw Kafka data + metadata) directly into staging.
        batch_df.select(
            "raw_value", "topic", "partition", "offset", "kafka_timestamp"
        ).write.mode("errorifexists").parquet(staging_paths["bronze"])

        # Write Silver (valid records) directly into staging.
        silver_cols = get_silver_columns(valid_batch.columns)
        valid_batch.select(*silver_cols).write.mode("errorifexists").parquet(staging_paths["silver"])

        # Write Quarantine (invalid records with reasons) directly into staging.
        quarantine_cols = [c for c in invalid_batch.columns if c != "record"]
        invalid_batch.select(*quarantine_cols).write.mode("errorifexists").parquet(staging_paths["quarantine"])

        # Verify the actual staged Parquet outputs before publishing any layer.
        # Existence alone is not enough: each layer must contain the expected
        # row count, otherwise the batch is incomplete and is preserved.
        expected_counts = {
            "bronze": total_count,
            "silver": valid_count,
            "quarantine": invalid_count,
        }
        for name, staging in staging_paths.items():
            if not path_exists(staging):
                raise RuntimeError(
                    f"Staged Parquet output is missing for batch {batch_id}: {staging}"
                )
            actual_count = self.spark.read.parquet(staging).count()
            if actual_count != expected_counts[name]:
                raise RuntimeError(
                    f"Staged Parquet count mismatch for {name} in batch {batch_id}: "
                    f"expected={expected_counts[name]}, actual={actual_count}. "
                    f"Preserving staging; no layer will be published."
                )

        # Publish all three layers. If any publication fails, the remaining
        # staging directories are preserved for diagnosis and no marker is
        # written, so a restart cannot treat the batch as committed.
        published_paths = {}
        for name, staging in staging_paths.items():
            publish_staging(staging, final_paths[name], spark=self.spark)
            published_paths[name] = final_paths[name]

        # Publish the commit marker last. If this fails the batch layers are
        # already published but the marker is absent, so a retry fails closed
        # rather than silently reprocessing.
        manifest = {
            "batch_id": batch_id,
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "total_count": total_count,
            "valid_count": valid_count,
            "invalid_count": invalid_count,
            "published_paths": published_paths,
        }
        _write_commit_marker(batch_id, manifest, self.spark)

        # Update statistics only after the batch is fully committed.
        self.batch_stats["total"] += total_count
        self.batch_stats["valid"] += valid_count
        self.batch_stats["invalid"] += invalid_count

        batch_time = time.time() - batch_start
        _notify_monitor(
            getattr(self, "_monitor", None),
            "record_batch_committed",
            batch_id,
            total_count,
            valid_count,
            invalid_count,
            batch_time,
        )
        _notify_monitor(getattr(self, "_monitor", None), "flush")
        logger.info(
            f"Batch {batch_id}: total={total_count:,} valid={valid_count:,} "
            f"invalid={invalid_count:,} time={batch_time:.2f}s"
        )

        if invalid_count > 0:
            # Log sample of errors
            errors = invalid_batch.select("error_reason", "transaction_id").limit(5).collect()
            for err in errors:
                logger.warning(f"  Invalid: {err['transaction_id']} - {err['error_reason']}")

    def start(self):
        """Start the streaming processor."""
        logger.info("Initializing Spark session...")
        self.spark = self._create_spark_session()
        self.spark.sparkContext.setLogLevel("WARN")

        logger.info("Creating Kafka stream...")
        raw_stream = self._create_kafka_stream()

        logger.info(f"Starting streaming query (checkpoint: {CHECKPOINT})...")
        self.query = (
            raw_stream.writeStream
            .foreachBatch(self._write_batch)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime="10 seconds")
            .start()
        )

        logger.info("Streaming query started. Press Ctrl+C to stop.")

        try:
            while self.running and self.query.isActive:
                # Monitor progress
                progress = self.query.lastProgress
                if progress:
                    logger.info(
                        f"Progress: batchId={progress.get('batchId')} "
                        f"inputRows={progress.get('numInputRows')} "
                        f"processedRows={progress.get('processedRowsPerSecond', 0):.0f}/sec"
                    )
                    # Per-source Kafka metrics. numInputRows here is the count
                    # read in this micro-batch, not a lifetime cumulative total.
                    for source in progress.get("sources", []) or []:
                        # Default to 0 for missing keys AND None values so
                        # numeric formatting never raises on a partial metric.
                        input_rate = source.get("inputRowsPerSecond") or 0
                        processed_rate = source.get("processedRowsPerSecond") or 0
                        logger.info(
                            f"Source: description={source.get('description')} "
                            f"startOffset={source.get('startOffset')} "
                            f"endOffset={source.get('endOffset')} "
                            f"numInputRows={source.get('numInputRows')} "
                            f"inputRowsPerSecond={input_rate:.0f}/sec "
                            f"processedRowsPerSecond={processed_rate:.0f}/sec"
                        )
                    _notify_monitor(getattr(self, "_monitor", None), "record_progress", progress)
                    _notify_monitor(getattr(self, "_monitor", None), "flush")
                time.sleep(30)

            if not self.running:
                logger.info("Shutdown requested, waiting for query to stop...")
                self.query.stop()
                self.query.awaitTermination()

        except Exception as e:
            logger.error(f"Streaming query failed: {e}", exc_info=True)
            self.batch_stats["errors"] += 1
            _notify_monitor(getattr(self, "_monitor", None), "record_error")
            _notify_monitor(getattr(self, "_monitor", None), "flush")
            raise
        finally:
            self._shutdown()

    def _shutdown(self):
        """Graceful shutdown."""
        logger.info("Shutting down...")
        try:
            if self.query and self.query.isActive:
                self.query.stop()
                self.query.awaitTermination()
        finally:
            if self.spark:
                self.spark.stop()
        _notify_monitor(getattr(self, "_monitor", None), "set_up", False)
        _notify_monitor(getattr(self, "_monitor", None), "flush")
        _notify_monitor(getattr(self, "_monitor", None), "stop")
        logger.info(
            f"Final stats: total={self.batch_stats['total']:,} "
            f"valid={self.batch_stats['valid']:,} "
            f"invalid={self.batch_stats['invalid']:,} "
            f"errors={self.batch_stats['errors']}"
        )


def main():
    processor = TransactionStreamProcessor()
    try:
        processor.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()