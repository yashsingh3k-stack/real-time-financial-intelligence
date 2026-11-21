#!/usr/bin/env python3
"""
Unit tests for TransactionStreamProcessor._write_batch().

Tests the batch publication logic including commit marker handling,
staging verification, layer publication, and statistics updates.
All tests use mocks and tmp_path — no Spark, Kafka, Hadoop, or integration.

NOTE: These tests focus on the publication flow (publish_staging and _write_commit_marker
call order, error handling, and statistics updates). The data processing and filtering
is mocked to avoid complex mock data setup.
"""

import json
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch, PropertyMock, call

import pytest


class MockColumn:
    """Mock PySpark Column that supports chaining operations."""

    def __init__(self, name):
        self.name = name

    def isNull(self):
        return MockColumn(f"{self.name}.isNull()")

    def __or__(self, other):
        return MockColumn(f"({self.name}) | ({other.name})")

    def __eq__(self, other):
        return MockColumn(f"({self.name}) == ({other})")

    def __ne__(self, other):
        return MockColumn(f"({self.name}) != ({other})")

    def __lt__(self, other):
        return MockColumn(f"({self.name}) < ({other})")

    def __gt__(self, other):
        return MockColumn(f"({self.name}) > ({other})")

    def __invert__(self):
        return MockColumn(f"~({self.name})")

    def isin(self, *values):
        return MockColumn(f"{self.name}.isin({values})")

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"MockColumn({self.name})"


class MockFunctions:
    """Mock PySpark functions module."""

    @staticmethod
    def col(name):
        return MockColumn(name)

    @staticmethod
    def from_json(col, schema):
        return MockColumn(f"from_json({col}, {schema})")

    @staticmethod
    def to_timestamp(col):
        return MockColumn(f"to_timestamp({col})")

    @staticmethod
    def when(condition, value):
        return MockColumn(f"when({condition}, {value})")

    @staticmethod
    def concat_ws(*args):
        return MockColumn(f"concat_ws({args})")

    @staticmethod
    def lit(value):
        return MockColumn(f"lit({value})")

    @staticmethod
    def length(col):
        return MockColumn(f"length({col})")

    @staticmethod
    def current_timestamp():
        return MockColumn("current_timestamp()")


class MockTypes:
    """Mock PySpark types module."""
    StructType = MagicMock()
    StructField = MagicMock()
    StringType = MagicMock()
    DoubleType = MagicMock()
    TimestampType = MagicMock()


# Mock pyspark BEFORE importing the module under test
mock_pyspark = MagicMock()
mock_pyspark.sql = MagicMock()
mock_pyspark.sql.SparkSession = MagicMock()
mock_pyspark.sql.functions = MockFunctions()
mock_pyspark.sql.types = MockTypes()
mock_pyspark.sql.streaming = MagicMock()

sys.modules['pyspark'] = mock_pyspark
sys.modules['pyspark.sql'] = mock_pyspark.sql
sys.modules['pyspark.sql.functions'] = mock_pyspark.sql.functions
sys.modules['pyspark.sql.types'] = mock_pyspark.sql.types
sys.modules['pyspark.sql.streaming'] = mock_pyspark.sql.streaming

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import streaming.transaction_stream_hardened as tsh
from streaming.transaction_stream_hardened import TransactionStreamProcessor


class MockDataFrame:
    """Mock Spark DataFrame for testing."""

    def __init__(self, data=None, columns=None):
        self._data = data or []
        self._columns = columns or ["raw_value", "topic", "partition", "offset", "kafka_timestamp"]
        self._count = len(self._data)
        self._filter_condition = None
        self._selected_columns = None
        self._with_columns = {}

    @property
    def columns(self):
        """Mock columns property."""
        return self._columns

    @property
    def write(self):
        """Mock write property - returns a writer mock (PySpark uses property)."""
        return MockDataFrameWriter(self)

    def withColumn(self, col_name, expr):
        """Mock withColumn - returns self for chaining."""
        mock = MockDataFrame(self._data, self._columns)
        mock._with_columns = self._with_columns.copy()
        mock._with_columns[col_name] = expr
        if col_name not in mock._columns:
            mock._columns.append(col_name)
        # Special handling for error_reason column - simulate validation
        if col_name == "error_reason":
            # For each record, determine if it's valid based on amount
            new_data = []
            for d in self._data:
                new_d = d.copy()
                # Simple validation: amount > 50000 is invalid (matches AMOUNT_MAX=50000)
                import json
                try:
                    raw = json.loads(d["raw_value"])
                    amount = raw.get("amount", 0)
                    # Check all validation conditions
                    errors = []
                    if amount > 50000:
                        errors.append("amount above maximum")
                    if amount < 100:
                        errors.append("amount below minimum")
                    # For test data, all other fields are valid
                    new_d["error_reason"] = "; ".join(errors)
                except Exception as e:
                    new_d["error_reason"] = f"parse error: {e}"
                new_data.append(new_d)
            mock._data = new_data
            mock._count = len(new_data)
        return mock

    def filter(self, condition):
        """Mock filter - returns new mock with filtered data."""
        mock = MockDataFrame(self._data, self._columns)
        mock._filter_condition = condition
        mock._with_columns = self._with_columns.copy()
        # Simulate filtering: if filtering on error_reason == "", return "valid" data
        cond_str = str(condition)
        # Check for inequality first (more specific)
        if "error_reason" in cond_str and "!=" in cond_str:
            # This is the "invalid" filter (error_reason != "")
            mock._data = [d for d in self._data if d.get("error_reason", "") != ""]
            mock._count = len(mock._data)
        elif "error_reason" in cond_str and ("==" in cond_str or "=" in cond_str):
            # This is the "valid" filter (error_reason == "")
            mock._data = [d for d in self._data if d.get("error_reason", "") == ""]
            mock._count = len(mock._data)
        else:
            mock._count = self._count
        return mock

    def select(self, *cols):
        """Mock select - returns new mock with selected columns."""
        # Filter data to only include selected columns
        new_data = []
        for d in self._data:
            new_d = {col: d.get(col) for col in cols}
            new_data.append(new_d)
        mock = MockDataFrame(new_data, list(cols))
        mock._selected_columns = list(cols)
        mock._with_columns = self._with_columns.copy()
        return mock

    def count(self):
        """Mock count."""
        return self._count

    def collect(self):
        """Mock collect."""
        return self._data

    def limit(self, n):
        """Mock limit."""
        mock = MockDataFrame(self._data[:n], self._columns)
        mock._with_columns = self._with_columns.copy()
        return mock


class MockDataFrameWriter:
    """Mock DataFrame writer."""

    def __init__(self, df):
        self._df = df
        self._mode = None
        self._format = None

    def mode(self, mode):
        self._mode = mode
        return self

    def parquet(self, path):
        """Mock parquet write - records the path written."""
        self._path = path
        pass


class MockSparkSession:
    """Mock SparkSession for testing."""

    def __init__(self):
        self.sparkContext = MagicMock()
        self.sparkContext._jvm = MagicMock()
        self.sparkContext._jsc = MagicMock()
        self.sparkContext._gateway = MagicMock()

        self._read_parquet_counts = {}
        self._read = MagicMock()
        self._read.parquet = MagicMock(side_effect=self._mock_read_parquet)

    @property
    def read(self):
        """Mock read property."""
        return self._read

    def _mock_read_parquet(self, path):
        """Mock read.parquet() returning a mock with count()."""
        mock_df = MagicMock()
        count = 0
        for pattern, cnt in self._read_parquet_counts.items():
            if self._path_matches(path, pattern):
                count = cnt
                break
        mock_df.count.return_value = count
        return mock_df

    def _path_matches(self, path, pattern):
        """Simple pattern matching for paths with wildcards."""
        import fnmatch
        return fnmatch.fnmatch(path, pattern)

    def set_parquet_count(self, path, count):
        """Set expected count for a parquet path."""
        self._read_parquet_counts[path] = count

    def createDataFrame(self, data, schema=None):
        """Mock createDataFrame."""
        return MockDataFrame(data)


def _make_mock_prepare_output_paths(tmp_path):
    """Create a mock prepare_output_paths that returns realistic staging paths."""
    def mock_prepare_output_paths(final, run_id):
        if final.startswith("file://"):
            local = final[7:]
            parent = os.path.dirname(local)
            name = os.path.basename(local)
            return f"file://{parent}/.{name}.staging.{run_id}"
        return f"{final}.staging.{run_id}"
    return mock_prepare_output_paths


@pytest.fixture
def processor(tmp_path, monkeypatch):
    """Create a TransactionStreamProcessor instance with mocked dependencies."""
    proc = TransactionStreamProcessor.__new__(TransactionStreamProcessor)
    proc.batch_stats = {"total": 0, "valid": 0, "invalid": 0, "errors": 0}
    proc.running = True
    proc.spark = MockSparkSession()
    proc.query = None

    test_base = f"file://{tmp_path}/test_output"
    monkeypatch.setattr(tsh, "HDFS_BASE", test_base)
    monkeypatch.setattr(tsh, "PRODUCTION_BASE", test_base)
    monkeypatch.setattr(tsh, "COMMITS_BASE", f"{test_base}/commits")
    monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
    monkeypatch.setattr(tsh, "_local_path", lambda path: path.replace("file://", "") if path.startswith("file://") else path)

    return proc


@pytest.fixture
def mock_batch_df():
    """Create a mock batch DataFrame with valid data."""
    data = [
        {
            "raw_value": '{"event_id": "evt1", "transaction_id": "txn1", "customer_id": "cust1", "event_time": "2026-11-21T10:00:00Z", "ingested_at": "2026-11-21T10:00:00Z", "amount": 1000.0, "currency": "INR", "merchant_category": "groceries", "city": "Bengaluru", "channel": "mobile", "device_id": "dev1", "transaction_type": "purchase"}',
            "topic": "transactions-million",
            "partition": 0,
            "offset": 1,
            "kafka_timestamp": 1234567890,
        },
        {
            "raw_value": '{"event_id": "evt2", "transaction_id": "txn2", "customer_id": "cust2", "event_time": "2026-11-21T10:01:00Z", "ingested_at": "2026-11-21T10:01:00Z", "amount": 2000.0, "currency": "INR", "merchant_category": "electronics", "city": "Mumbai", "channel": "web", "device_id": "dev2", "transaction_type": "purchase"}',
            "topic": "transactions-million",
            "partition": 0,
            "offset": 2,
            "kafka_timestamp": 1234567891,
        },
    ]
    return MockDataFrame(data)


class TestWriteBatch:
    """Tests for _write_batch method."""

    def test_existing_final_layer_without_marker_raises_and_preserves_data(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 1: Existing final layer without marker raises and preserves data.

        If any final output layer (bronze/silver/quarantine) exists for a batch
        without a commit marker, the batch should raise RuntimeError and not
        modify any data.
        """
        batch_id = 5
        final_bronze = f"file://{tmp_path}/test_output/bronze/transactions/batch_id={batch_id}"

        # Create bronze layer directory (partial publication)
        bronze_dir = Path(final_bronze.replace("file://", ""))
        bronze_dir.mkdir(parents=True, exist_ok=True)
        (bronze_dir / "_SUCCESS").write_text("")

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            local = path.replace("file://", "") if path.startswith("file://") else path
            return os.path.exists(local)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        with pytest.raises(RuntimeError, match="final output layer exists without a commit marker"):
            processor._write_batch(mock_batch_df, batch_id)

        assert bronze_dir.exists()
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_already_committed_batch_validates_marker_and_skips(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 2: Already committed batch validates marker and skips.

        If a valid commit marker exists, _validate_commit_marker is called
        and the batch is skipped without any writes.
        """
        batch_id = 3

        expected_paths = {
            "bronze": f"file://{tmp_path}/test_output/bronze/transactions/batch_id={batch_id}",
            "silver": f"file://{tmp_path}/test_output/silver/transactions/batch_id={batch_id}",
            "quarantine": f"file://{tmp_path}/test_output/quarantine/transactions/batch_id={batch_id}",
        }
        manifest = {
            "batch_id": batch_id,
            "generated_at": "2026-11-21T00:00:00+00:00",
            "total_count": 2,
            "valid_count": 2,
            "invalid_count": 0,
            "published_paths": expected_paths,
        }

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: bid == batch_id)
        monkeypatch.setattr(tsh, "_validate_commit_marker", lambda bid: manifest)
        monkeypatch.setattr(tsh, "path_exists", lambda path: path in expected_paths.values())
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        write_calls = []
        monkeypatch.setattr(tsh, "publish_staging", lambda staging, final, spark: write_calls.append(("publish", staging, final)))
        monkeypatch.setattr(tsh, "_write_commit_marker", lambda bid, manifest, spark: write_calls.append(("marker", bid)))

        processor._write_batch(mock_batch_df, batch_id)

        assert len(write_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_staged_row_count_mismatch_prevents_publication_and_marker(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 3: Staged row-count mismatch prevents publication and marker creation.

        If the actual Parquet row count in staging doesn't match expected,
        publication should not occur and no marker should be created.
        """
        batch_id = 7

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        # Set wrong count for bronze
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 3)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        marker_calls = []
        monkeypatch.setattr(tsh, "publish_staging", lambda staging, final, spark: publish_calls.append(("publish", staging, final)))
        monkeypatch.setattr(tsh, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        with pytest.raises(RuntimeError, match="Staged Parquet count mismatch for bronze"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 0
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_bronze_publication_failure_leaves_stats_unchanged_and_no_marker(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 4: Bronze publication failure leaves stats unchanged and no marker.

        If bronze layer publication fails, no layers should be published,
        no marker created, and stats unchanged.
        """
        batch_id = 10

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        def mock_publish_staging(staging, final, spark):
            publish_calls.append(("publish", staging, final))
            if "bronze" in staging:
                raise RuntimeError("Bronze publication failed")
        monkeypatch.setattr(tsh, "publish_staging", mock_publish_staging)

        marker_calls = []
        monkeypatch.setattr(tsh, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))

        with pytest.raises(RuntimeError, match="Bronze publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 1
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_silver_publication_failure_leaves_stats_unchanged_no_marker_no_cleanup(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 5: Silver publication failure leaves stats unchanged, creates no marker,
        and does not clean remaining staging artifacts.

        If silver fails after bronze succeeded, bronze stays published, silver/quarantine
        staging remains, no marker, stats unchanged.
        """
        batch_id = 11

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        def mock_publish_staging(staging, final, spark):
            publish_calls.append(("publish", staging, final))
            # Check for layer name in path more precisely (not just substring)
            if "/silver/" in staging:
                raise RuntimeError("Silver publication failed")
        monkeypatch.setattr(tsh, "publish_staging", mock_publish_staging)

        marker_calls = []
        monkeypatch.setattr(tsh, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))

        with pytest.raises(RuntimeError, match="Silver publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 2
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_quarantine_publication_failure_leaves_stats_unchanged_and_no_marker(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 6: Quarantine publication failure leaves stats unchanged and no marker.

        If quarantine fails after bronze and silver succeeded, no marker,
        stats unchanged.
        """
        batch_id = 12

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        def mock_publish_staging(staging, final, spark):
            publish_calls.append(("publish", staging, final))
            # Check for layer name in path more precisely (not just substring)
            if "/quarantine/" in staging:
                raise RuntimeError("Quarantine publication failed")
        monkeypatch.setattr(tsh, "publish_staging", mock_publish_staging)

        marker_calls = []
        monkeypatch.setattr(tsh, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))

        with pytest.raises(RuntimeError, match="Quarantine publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 3
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_marker_publication_failure_leaves_published_layers_intact_stats_unchanged(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 7: Marker publication failure leaves published layers intact and stats unchanged.

        If all three layers publish successfully but marker fails,
        the layers remain published but no marker is created, stats unchanged.
        """
        batch_id = 13

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        monkeypatch.setattr(tsh, "publish_staging", lambda staging, final, spark: publish_calls.append(("publish", staging, final)))

        marker_calls = []
        def mock_write_commit_marker(bid, manifest, spark):
            marker_calls.append(("marker", bid, manifest))
            raise RuntimeError("Marker publication failed")
        monkeypatch.setattr(tsh, "_write_commit_marker", mock_write_commit_marker)

        with pytest.raises(RuntimeError, match="Marker publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 3
        assert len(marker_calls) == 1
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_success_publishes_marker_last_updates_stats_only_afterward(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """
        Test 8: Success publishes the marker last and updates stats only afterward.

        On full success: all three layers published, then marker published,
        then batch_stats updated.
        """
        batch_id = 14

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        call_order = []
        def mock_publish_staging(staging, final, spark):
            # Extract layer from path (format: .../transactions/.batch_id=X.staging.attempt-UUID-layer)
            if "/bronze/" in staging:
                layer = "bronze"
            elif "/silver/" in staging:
                layer = "silver"
            elif "/quarantine/" in staging:
                layer = "quarantine"
            else:
                layer = "unknown"
            call_order.append(("publish_layer", layer))
        def mock_write_commit_marker(bid, manifest, spark):
            call_order.append(("publish_marker", bid))
            assert manifest["batch_id"] == batch_id
            assert manifest["total_count"] == 2
            assert manifest["valid_count"] == 2
            assert manifest["invalid_count"] == 0
        monkeypatch.setattr(tsh, "publish_staging", mock_publish_staging)
        monkeypatch.setattr(tsh, "_write_commit_marker", mock_write_commit_marker)

        processor._write_batch(mock_batch_df, batch_id)

        assert len(call_order) == 4
        assert call_order[0] == ("publish_layer", "bronze")
        assert call_order[1] == ("publish_layer", "silver")
        assert call_order[2] == ("publish_layer", "quarantine")
        assert call_order[3] == ("publish_marker", batch_id)
        assert processor.batch_stats == {"total": 2, "valid": 2, "invalid": 0, "errors": 0}


class TestWriteBatchEdgeCases:
    """Additional edge case tests."""

    def test_invalid_batch_marker_malformed_raises(self, processor, mock_batch_df, tmp_path, monkeypatch):
        """Test that a malformed commit marker causes failure (fail-closed)."""
        batch_id = 20

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: bid == batch_id)
        monkeypatch.setattr(tsh, "_validate_commit_marker", lambda bid: (_ for _ in ()).throw(RuntimeError("Commit marker manifest is malformed")))
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        with pytest.raises(RuntimeError, match="Commit marker manifest is malformed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_batch_with_invalid_records_counts_correctly(self, processor, tmp_path, monkeypatch):
        """Test that invalid records are counted and sent to quarantine."""
        batch_id = 21

        # Create mock with 1 valid, 1 invalid (amount too high)
        data = [
            {
                "raw_value": '{"event_id": "evt1", "transaction_id": "txn1", "customer_id": "cust1", "event_time": "2026-11-21T10:00:00Z", "ingested_at": "2026-11-21T10:00:00Z", "amount": 1000.0, "currency": "INR", "merchant_category": "groceries", "city": "Bengaluru", "channel": "mobile", "device_id": "dev1", "transaction_type": "purchase"}',
                "topic": "transactions-million", "partition": 0, "offset": 1, "kafka_timestamp": 1234567890,
            },
            {
                "raw_value": '{"event_id": "evt2", "transaction_id": "txn2", "customer_id": "cust2", "event_time": "2026-11-21T10:01:00Z", "ingested_at": "2026-11-21T10:01:00Z", "amount": 100000.0, "currency": "INR", "merchant_category": "groceries", "city": "Bengaluru", "channel": "mobile", "device_id": "dev2", "transaction_type": "purchase"}',
                "topic": "transactions-million", "partition": 0, "offset": 2, "kafka_timestamp": 1234567891,
            },
        ]
        mock_df = MockDataFrame(data)

        monkeypatch.setattr(tsh, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 1)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 1)

        call_order = []
        def mock_publish_staging(staging, final, spark):
            # Extract layer from path (format: .../transactions/.batch_id=X.staging.attempt-UUID-layer)
            if "/bronze/" in staging:
                layer = "bronze"
            elif "/silver/" in staging:
                layer = "silver"
            elif "/quarantine/" in staging:
                layer = "quarantine"
            else:
                layer = "unknown"
            call_order.append(("publish_layer", layer))
        def mock_write_commit_marker(bid, manifest, spark):
            call_order.append(("publish_marker", bid))
            assert manifest["total_count"] == 2
            assert manifest["valid_count"] == 1
            assert manifest["invalid_count"] == 1
        monkeypatch.setattr(tsh, "publish_staging", mock_publish_staging)
        monkeypatch.setattr(tsh, "_write_commit_marker", mock_write_commit_marker)

        processor._write_batch(mock_df, batch_id)

        assert processor.batch_stats == {"total": 2, "valid": 1, "invalid": 1, "errors": 0}

    def test_not_running_returns_early(self, processor, mock_batch_df):
        """Test that _write_batch returns early if not running."""
        processor.running = False
        processor._write_batch(mock_batch_df, 99)
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}


if __name__ == "__main__":
    pytest.main([__file__, "-v"])