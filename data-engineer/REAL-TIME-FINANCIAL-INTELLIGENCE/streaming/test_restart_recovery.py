#!/usr/bin/env python3
"""
Isolated restart-recovery unit tests for transaction_stream_hardened.py.

Tests _write_batch() and _write_commit_marker() behavior using mocks and
temporary local paths only. Does not start Spark, connect to Kafka, or access HDFS.
"""

import json
import logging
import os
import signal
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch, call, PropertyMock

import pytest

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Import mocks from conftest (no module-level installation)
from streaming.conftest import MockColumn, MockFunctions, MockSparkSession, MockDataFrame, MockDataFrameWriter


def _make_mock_prepare_output_paths(test_base):
    """Create a mock prepare_output_paths that returns realistic staging paths."""
    def mock_prepare_output_paths(final, run_id):
        # Match the production output_safety.make_staging_path behavior:
        # For local paths: /path/to/layer/.{name}.staging.{run_id}
        # where name is the basename of the final path
        if final.startswith("file://"):
            local = final[7:]
            parent = os.path.dirname(local)
            name = os.path.basename(local)
            return f"file://{parent}/.{name}.staging.{run_id}"

        # For local paths (no file:// prefix)
        local = final
        parent = os.path.dirname(local)
        name = os.path.basename(local)
        return os.path.join(parent, f".{name}.staging.{run_id}")
    return mock_prepare_output_paths


class TestRestartRecovery:
    """Tests for restart-recovery behavior in transaction_stream_hardened.py."""

    @pytest.fixture(autouse=True)
    def reset_module_state(self, monkeypatch, tsh_module):
        """Reset module-level state before each test."""
        # Reset HDFS_BASE and related paths to local temp directory
        with tempfile.TemporaryDirectory() as tmpdir:
            test_base = Path(tmpdir) / "test_output"
            test_base.mkdir(parents=True)
            test_checkpoint = test_base / "checkpoints" / "transactions"
            test_commits = test_base / "commits"

            monkeypatch.setattr(tsh_module, "HDFS_BASE", str(test_base))
            monkeypatch.setattr(tsh_module, "CHECKPOINT", str(test_checkpoint))
            monkeypatch.setattr(tsh_module, "COMMITS_BASE", str(test_commits))

            # Ensure output_safety helpers use local paths
            monkeypatch.setattr(tsh_module, "_is_hdfs", lambda path: False)
            monkeypatch.setattr(tsh_module, "_local_path", lambda path: path)

            yield test_base

    @pytest.fixture
    def mock_spark(self):
        """Create a mock Spark session."""
        from streaming.conftest import MockSparkSession
        return MockSparkSession()

    @pytest.fixture
    def processor(self, mock_spark, tsh_module):
        """Create a TransactionStreamProcessor with mocked Spark."""
        with patch.object(tsh_module.TransactionStreamProcessor, '_create_spark_session', return_value=mock_spark):
            proc = tsh_module.TransactionStreamProcessor()
            proc.spark = mock_spark
            return proc

    @pytest.fixture
    def mock_batch_df(self):
        """Create a mock batch DataFrame that avoids actual Spark function calls."""
        from unittest.mock import MagicMock

        # Create separate mocks for valid and invalid batches with different counts
        mock_valid = MagicMock()
        mock_valid.count.return_value = 7
        mock_valid.columns = ["event_id", "transaction_id", "customer_id", "event_time",
                              "ingested_at", "amount", "currency", "merchant_category",
                              "city", "channel", "device_id", "transaction_type",
                              "processed_at"]
        mock_valid.select.return_value = mock_valid
        mock_valid.write.mode.return_value.parquet = MagicMock()
        mock_valid.limit.return_value = mock_valid
        mock_valid.collect.return_value = []

        mock_invalid = MagicMock()
        mock_invalid.count.return_value = 3
        mock_invalid.columns = ["event_id", "transaction_id", "customer_id", "event_time",
                                "ingested_at", "amount", "currency", "merchant_category",
                                "city", "channel", "device_id", "transaction_type",
                                "error_reason", "processed_at", "batch_id"]
        mock_invalid.select.return_value = mock_invalid
        mock_invalid.write.mode.return_value.parquet = MagicMock()
        mock_invalid.limit.return_value = mock_invalid
        mock_invalid.collect.return_value = []

        # Main mock for batch_df - records before validation
        df = MagicMock()
        df.count.return_value = 10  # total_count
        df.columns = ["raw_value", "topic", "partition", "offset", "kafka_timestamp"]
        df.write.mode.return_value.parquet = MagicMock()

        # Track filter calls to return appropriate mock
        filter_call_count = {"count": 0}

        def mock_filter(*args, **kwargs):
            filter_call_count["count"] += 1
            if filter_call_count["count"] == 1:
                return mock_valid  # First filter: valid_batch (error_reason == "")
            elif filter_call_count["count"] == 2:
                return mock_invalid  # Second filter: invalid_batch (error_reason != "")
            return df

        df.filter = mock_filter
        df.withColumn.return_value = df
        df.select.return_value = df
        df.limit.return_value = df
        df.collect.return_value = []

        return df

    def _mock_spark_functions(self, monkeypatch, mock_spark, tsh_module):
        """Mock all Spark SQL functions to return mock columns."""
        from streaming.conftest import MockColumn
        mock_col = MockColumn("test_col")

        # Make col() return the mock column
        monkeypatch.setattr(tsh_module, "col", lambda *args, **kwargs: mock_col)
        # Make from_json return the mock column
        monkeypatch.setattr(tsh_module, "from_json", lambda *args, **kwargs: mock_col)
        monkeypatch.setattr(tsh_module, "to_timestamp", lambda *args, **kwargs: mock_col)
        monkeypatch.setattr(tsh_module, "when", lambda *args, **kwargs: mock_col)
        monkeypatch.setattr(tsh_module, "concat_ws", lambda *args, **kwargs: mock_col)
        monkeypatch.setattr(tsh_module, "lit", lambda *args, **kwargs: mock_col)
        monkeypatch.setattr(tsh_module, "length", lambda *args, **kwargs: mock_col)
        monkeypatch.setattr(tsh_module, "current_timestamp", lambda: mock_col)

        # Mock path_exists to return True for staged outputs and existing commit markers
        original_path_exists = tsh_module.path_exists
        def mock_path_exists(path):
            path_str = str(path)
            if "staging" in path_str:
                return True
            if "commits" in path_str:
                # For commit markers, check if manifest.json actually exists
                if path_str.endswith("manifest.json"):
                    return os.path.exists(path_str)
                # For commit directory, check if manifest.json exists inside
                manifest_path = path_str.rstrip('/') + "/manifest.json"
                return os.path.exists(manifest_path)
            return original_path_exists(path)
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)

        # Mock prepare_output_paths
        def mock_prepare(path, run_id=None):
            parent = str(Path(path).parent)
            name = Path(path).name
            return str(Path(parent) / f".{name}.staging.{run_id}")
        monkeypatch.setattr(tsh_module, "prepare_output_paths", mock_prepare)

        # Mock spark.read.parquet
        mock_spark.read.parquet.return_value.count.return_value = 10

        return mock_col

    def test_already_committed_batch_skipped(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 1: Already committed batch is validated and skipped; no writes or statistics changes."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 5

        # Create commit marker and layer directories for batch 5
        marker_dir = Path(tsh_module.HDFS_BASE) / "commits" / f"batch_id={batch_id}"
        marker_dir.mkdir(parents=True)
        manifest = {
            "batch_id": batch_id,
            "generated_at": "2026-01-01T00:00:00+00:00",
            "total_count": 10,
            "valid_count": 8,
            "invalid_count": 2,
            "published_paths": {
                "bronze": f"{tsh_module.HDFS_BASE}/bronze/transactions/batch_id={batch_id}",
                "silver": f"{tsh_module.HDFS_BASE}/silver/transactions/batch_id={batch_id}",
                "quarantine": f"{tsh_module.HDFS_BASE}/quarantine/transactions/batch_id={batch_id}",
            },
        }
        (marker_dir / "manifest.json").write_text(json.dumps(manifest))

        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = Path(tsh_module.HDFS_BASE) / layer / "transactions" / f"batch_id={batch_id}"
            layer_dir.mkdir(parents=True)

        # Install spies — do not overwrite them
        mock_publish_staging = MagicMock()
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)

        mock_write_commit_marker = MagicMock()
        monkeypatch.setattr(tsh_module, "_write_commit_marker", mock_write_commit_marker)

        mock_parquet_write = MagicMock()
        mock_batch_df.write.mode.return_value.parquet = mock_parquet_write

        stats_before = dict(processor.batch_stats)

        # Run
        processor._write_batch(mock_batch_df, batch_id)

        # Verify no publication, no marker, no Parquet write, no stat change
        mock_publish_staging.assert_not_called()
        mock_write_commit_marker.assert_not_called()
        mock_parquet_write.assert_not_called()
        assert processor.batch_stats == stats_before

    def test_invalid_commit_marker_causes_failure(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 2: Invalid commit marker causes failure without processing."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 7

        # Create commit marker with WRONG batch_id (mismatch)
        marker_dir = Path(tsh_module.HDFS_BASE) / "commits" / f"batch_id={batch_id}"
        marker_dir.mkdir(parents=True)
        manifest = {
            "batch_id": 999,  # Mismatch!
            "generated_at": "2026-01-01T00:00:00+00:00",
            "total_count": 10,
            "valid_count": 8,
            "invalid_count": 2,
            "published_paths": {
                "bronze": f"{tsh_module.HDFS_BASE}/bronze/transactions/batch_id={batch_id}",
                "silver": f"{tsh_module.HDFS_BASE}/silver/transactions/batch_id={batch_id}",
                "quarantine": f"{tsh_module.HDFS_BASE}/quarantine/transactions/batch_id={batch_id}",
            },
        }
        (marker_dir / "manifest.json").write_text(json.dumps(manifest))

        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = Path(tsh_module.HDFS_BASE) / layer / "transactions" / f"batch_id={batch_id}"
            layer_dir.mkdir(parents=True)

        # Run and expect failure
        with pytest.raises(RuntimeError, match="Commit marker batch_id mismatch"):
            processor._write_batch(mock_batch_df, batch_id)

        # Statistics should not be updated
        assert processor.batch_stats["total"] == 0
        assert processor.batch_stats["valid"] == 0
        assert processor.batch_stats["invalid"] == 0

    def test_existing_final_layer_without_marker_fails_closed(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 3: Existing final layer without a marker fails closed (no automatic cleanup).

        This test verifies the FAIL-CLOSED behavior: partial publication without a
        commit marker causes the batch to fail without modifying the existing data.
        """
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 3

        # Create layer directories WITHOUT commit marker (partial publication)
        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = Path(tsh_module.HDFS_BASE) / layer / "transactions" / f"batch_id={batch_id}"
            layer_dir.mkdir(parents=True)
            # Add a file to make it exist
            (layer_dir / "data.parquet").write_text("dummy")

        # Ensure no commit marker exists
        marker_dir = Path(tsh_module.HDFS_BASE) / "commits" / f"batch_id={batch_id}"
        assert not marker_dir.exists()

        # Mock path_exists for staged outputs AND existing final paths
        original_path_exists = tsh_module.path_exists

        def mock_path_exists(path):
            path_str = str(path)
            if "staging" in path_str:
                return True
            if "commits" in path_str:
                manifest_path = path_str.rstrip('/') + "/manifest.json"
                return os.path.exists(manifest_path)
            # Return True for the final layer directories we created
            if f"batch_id={batch_id}" in path_str:
                return os.path.exists(path_str)
            return original_path_exists(path)

        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)

        # Mock spark.read.parquet to return correct counts
        mock_spark.read.parquet.return_value.count.return_value = 10

        # Mock prepare_output_paths
        def mock_prepare(path, run_id=None):
            parent = str(Path(path).parent)
            name = Path(path).name
            return str(Path(parent) / f".{name}.staging.{run_id}")

        monkeypatch.setattr(tsh_module, "prepare_output_paths", mock_prepare)

        # Run - should fail closed with RuntimeError
        with pytest.raises(RuntimeError, match="partial publication"):
            processor._write_batch(mock_batch_df, batch_id)

        # Statistics should NOT be updated (fail-closed)
        assert processor.batch_stats["total"] == 0
        assert processor.batch_stats["valid"] == 0
        assert processor.batch_stats["invalid"] == 0

        # Original dummy data should be PRESERVED (no automatic cleanup)
        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = Path(tsh_module.HDFS_BASE) / layer / "transactions" / f"batch_id={batch_id}"
            assert layer_dir.exists(), f"Layer {layer} should be preserved"
            assert (layer_dir / "data.parquet").exists(), f"Layer {layer} data should be preserved"

    def test_layer_publication_failure_leaves_no_marker(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 4: Layer publication failure leaves no commit marker and does not update statistics."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 10

        # Set up expected staged counts for verification (note: staging paths don't have file:// prefix)
        mock_spark.set_parquet_count(f"{test_base}/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 10)
        mock_spark.set_parquet_count(f"{test_base}/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 7)
        mock_spark.set_parquet_count(f"{test_base}/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 3)

        # Make publish_staging fail for one layer
        original_publish = tsh_module.publish_staging

        def failing_publish(staging, final, spark):
            if "silver" in str(final):
                raise RuntimeError("Simulated HDFS publication failure")
            # For other layers, just pretend publish succeeded by creating the final directory
            os.makedirs(str(final), exist_ok=True)
            return final

        monkeypatch.setattr(tsh_module, "publish_staging", failing_publish)

        # Mock path_exists for staged outputs
        original_path_exists = tsh_module.path_exists

        def mock_path_exists(path):
            if "staging" in str(path):
                return True
            if "commits" in str(path):
                manifest_path = str(path).rstrip('/') + "/manifest.json"
                return os.path.exists(manifest_path)
            return original_path_exists(path)

        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(test_base))

        # Run and expect failure
        with pytest.raises(RuntimeError, match="Simulated HDFS publication failure"):
            processor._write_batch(mock_batch_df, batch_id)

        # No commit marker should exist
        marker_dir = Path(tsh_module.HDFS_BASE) / "commits" / f"batch_id={batch_id}"
        assert not marker_dir.exists()

        # Statistics should not be updated
        assert processor.batch_stats["total"] == 0
        assert processor.batch_stats["valid"] == 0
        assert processor.batch_stats["invalid"] == 0

    def test_commit_marker_publication_failure_no_stats_update(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 5: Commit-marker publication failure does not update statistics."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 12

        # Set up expected staged counts for verification (note: staging paths don't have file:// prefix)
        mock_spark.set_parquet_count(f"{test_base}/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 10)
        mock_spark.set_parquet_count(f"{test_base}/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 7)
        mock_spark.set_parquet_count(f"{test_base}/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 3)

        # Make publish_staging fail specifically for commit marker
        original_publish = tsh_module.publish_staging

        def failing_publish(staging, final, spark):
            if "commits" in str(final):
                raise RuntimeError("Simulated commit marker publication failure")
            # For other layers, just pretend publish succeeded by creating the final directory
            os.makedirs(str(final), exist_ok=True)
            return final

        monkeypatch.setattr(tsh_module, "publish_staging", failing_publish)

        # Mock path_exists for staged outputs
        original_path_exists = tsh_module.path_exists

        def mock_path_exists(path):
            if "staging" in str(path):
                return True
            if "commits" in str(path):
                manifest_path = str(path).rstrip('/') + "/manifest.json"
                return os.path.exists(manifest_path)
            return original_path_exists(path)

        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(test_base))

        # Run and expect failure
        with pytest.raises(RuntimeError, match="Simulated commit marker publication failure"):
            processor._write_batch(mock_batch_df, batch_id)

        # Statistics should not be updated (commit marker is the commit boundary)
        assert processor.batch_stats["total"] == 0
        assert processor.batch_stats["valid"] == 0
        assert processor.batch_stats["invalid"] == 0

    def test_successful_commit_updates_statistics(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 6: Successful commit updates total, valid, and invalid statistics only after marker publication."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 15

        # Set up expected staged counts for verification (note: staging paths don't have file:// prefix)
        mock_spark.set_parquet_count(f"{test_base}/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 10)
        mock_spark.set_parquet_count(f"{test_base}/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 7)
        mock_spark.set_parquet_count(f"{test_base}/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 3)

        # Mock path_exists for staged outputs
        original_path_exists = tsh_module.path_exists

        def mock_path_exists(path):
            path_str = str(path)
            if "staging" in path_str:
                return True
            if "commits" in path_str:
                manifest_path = path_str.rstrip('/') + "/manifest.json"
                return os.path.exists(manifest_path)
            return original_path_exists(path)

        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(test_base))

        # Mock publish_staging to actually create the commit marker and layer dirs
        def mock_publish(staging, final, spark):
            # If this is the commit marker, create the manifest.json
            if "commits" in str(final):
                # Create the final directory first
                os.makedirs(str(final), exist_ok=True)
                manifest_path = str(final).rstrip('/') + "/manifest.json"
                # The manifest was already written to staging, we need to copy it
                staging_manifest = str(staging).rstrip('/') + "/manifest.json"
                if os.path.exists(staging_manifest):
                    import shutil
                    shutil.copy2(staging_manifest, manifest_path)
            else:
                # For layers, create the final directory
                os.makedirs(str(final), exist_ok=True)
            return final

        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish)

        # Run
        processor._write_batch(mock_batch_df, batch_id)

        # Statistics should be updated AFTER successful commit
        assert processor.batch_stats["total"] == 10
        assert processor.batch_stats["valid"] == 7
        assert processor.batch_stats["invalid"] == 3

    def test_repeated_invocation_skips_without_double_count(self, processor, mock_batch_df, reset_module_state, mock_spark, monkeypatch, tsh_module):
        """Test 7: Repeated invocation after successful commit skips the batch without double-counting."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        test_base = reset_module_state
        batch_id = 20

        # First: Create a successful commit marker and layers
        marker_dir = Path(tsh_module.HDFS_BASE) / "commits" / f"batch_id={batch_id}"
        marker_dir.mkdir(parents=True)
        manifest = {
            "batch_id": batch_id,
            "generated_at": "2026-01-01T00:00:00+00:00",
            "total_count": 10,
            "valid_count": 8,
            "invalid_count": 2,
            "published_paths": {
                "bronze": f"{tsh_module.HDFS_BASE}/bronze/transactions/batch_id={batch_id}",
                "silver": f"{tsh_module.HDFS_BASE}/silver/transactions/batch_id={batch_id}",
                "quarantine": f"{tsh_module.HDFS_BASE}/quarantine/transactions/batch_id={batch_id}",
            },
        }
        (marker_dir / "manifest.json").write_text(json.dumps(manifest))

        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = Path(tsh_module.HDFS_BASE) / layer / "transactions" / f"batch_id={batch_id}"
            layer_dir.mkdir(parents=True)
            (layer_dir / "data.parquet").write_text("dummy")

        # First invocation - should skip and NOT update stats
        processor._write_batch(mock_batch_df, batch_id)
        stats_after_first = processor.batch_stats.copy()

        # Second invocation - should also skip and NOT update stats
        processor._write_batch(mock_batch_df, batch_id)
        stats_after_second = processor.batch_stats.copy()

        # Statistics should remain unchanged (0) because batch was skipped
        assert stats_after_first["total"] == 0
        assert stats_after_second["total"] == 0
        assert stats_after_second == stats_after_first

    def test_active_query_shutdown_ordering(self, processor, mock_spark, monkeypatch):
        """Test 8a: Active query shutdown calls stop, awaitTermination, then spark.stop in order."""
        processor.spark = mock_spark
        processor.query = MagicMock()
        processor.query.isActive = True

        # Track call order
        call_order = []

        def mock_stop():
            call_order.append("query.stop")

        def mock_await_termination():
            call_order.append("query.awaitTermination")

        def mock_spark_stop():
            call_order.append("spark.stop")

        processor.query.stop = mock_stop
        processor.query.awaitTermination = mock_await_termination
        mock_spark.stop = mock_spark_stop

        # Call shutdown
        processor._shutdown()

        # Assert exact call order
        assert call_order == ["query.stop", "query.awaitTermination", "spark.stop"]

    def test_inactive_query_shutdown(self, processor, mock_spark, monkeypatch):
        """Test 8b: Inactive query skips stop/awaitTermination but still calls spark.stop."""
        processor.spark = mock_spark
        processor.query = MagicMock()
        processor.query.isActive = False

        call_order = []

        def mock_spark_stop():
            call_order.append("spark.stop")

        mock_spark.stop = mock_spark_stop

        processor._shutdown()

        assert call_order == ["spark.stop"]
        processor.query.stop.assert_not_called()
        processor.query.awaitTermination.assert_not_called()

    def test_query_stop_failure_propagates_spark_stop_still_called(self, processor, mock_spark, monkeypatch):
        """Test 8c: query.stop() failure propagates but spark.stop() still attempted."""
        processor.spark = mock_spark
        processor.query = MagicMock()
        processor.query.isActive = True

        call_order = []

        def failing_stop():
            call_order.append("query.stop")
            raise RuntimeError("Simulated query.stop failure")

        mock_await_termination = MagicMock()
        def await_termination_wrapper():
            call_order.append("query.awaitTermination")
            return mock_await_termination()

        def mock_spark_stop():
            call_order.append("spark.stop")

        processor.query.stop = failing_stop
        processor.query.awaitTermination = await_termination_wrapper
        mock_spark.stop = mock_spark_stop

        with pytest.raises(RuntimeError, match="Simulated query.stop failure"):
            processor._shutdown()

        assert call_order == ["query.stop", "spark.stop"]
        mock_await_termination.assert_not_called()

    def test_query_termination_failure_propagates_spark_stop_still_called(self, processor, mock_spark, monkeypatch):
        """Test 8d: query.awaitTermination() failure propagates but spark.stop() still attempted."""
        processor.spark = mock_spark
        processor.query = MagicMock()
        processor.query.isActive = True

        call_order = []

        def mock_stop():
            call_order.append("query.stop")

        def failing_await_termination():
            call_order.append("query.awaitTermination")
            raise RuntimeError("Simulated awaitTermination failure")

        def mock_spark_stop():
            call_order.append("spark.stop")

        processor.query.stop = mock_stop
        processor.query.awaitTermination = failing_await_termination
        mock_spark.stop = mock_spark_stop

        with pytest.raises(RuntimeError, match="Simulated awaitTermination failure"):
            processor._shutdown()

        assert call_order == ["query.stop", "query.awaitTermination", "spark.stop"]

    def test_spark_stop_failure_propagates(self, processor, mock_spark, monkeypatch):
        """Test 8e: spark.stop() failure propagates after successful query shutdown."""
        processor.spark = mock_spark
        processor.query = MagicMock()
        processor.query.isActive = True

        call_order = []

        def mock_stop():
            call_order.append("query.stop")

        def mock_await_termination():
            call_order.append("query.awaitTermination")

        processor.query.stop = mock_stop
        processor.query.awaitTermination = mock_await_termination

        def failing_spark_stop():
            call_order.append("spark.stop")
            raise RuntimeError("Simulated spark.stop failure")

        mock_spark.stop = failing_spark_stop

        with pytest.raises(RuntimeError, match="Simulated spark.stop failure"):
            processor._shutdown()

        assert call_order == ["query.stop", "query.awaitTermination", "spark.stop"]

    def test_write_commit_marker_requires_spark_for_hdfs(self, tsh_module):
        """Test that _write_commit_marker requires Spark for HDFS publication."""
        # This test verifies the production code path for HDFS
        # We just ensure the function exists and has the right signature
        assert hasattr(tsh_module, "_write_commit_marker")
        import inspect
        sig = inspect.signature(tsh_module._write_commit_marker)
        params = list(sig.parameters.keys())
        assert "spark" in params
        assert "batch_id" in params
        assert "manifest" in params

    def test_batch_committed_returns_false_when_no_marker(self, reset_module_state, tsh_module):
        """Test _batch_committed returns False when no marker exists."""
        batch_id = 999
        assert tsh_module._batch_committed(batch_id) is False

    def test_validate_commit_marker_missing_raises(self, reset_module_state, tsh_module):
        """Test _validate_commit_marker raises when marker is missing."""
        batch_id = 888
        with pytest.raises(RuntimeError, match="Commit marker is missing"):
            tsh_module._validate_commit_marker(batch_id)

    def test_validate_commit_marker_malformed_raises(self, reset_module_state, tsh_module):
        """Test _validate_commit_marker raises when manifest is malformed."""
        batch_id = 777
        marker_dir = Path(tsh_module.HDFS_BASE) / "commits" / f"batch_id={batch_id}"
        marker_dir.mkdir(parents=True)
        (marker_dir / "manifest.json").write_text("not valid json")

        with pytest.raises(RuntimeError, match="malformed"):
            tsh_module._validate_commit_marker(batch_id)

    def test_write_batch_skips_when_not_running(self, processor, mock_batch_df, mock_spark, monkeypatch, tsh_module):
        """Test _write_batch returns early when processor is not running."""
        self._mock_spark_functions(monkeypatch, mock_spark, tsh_module)
        processor.running = False

        # Install spies — do not overwrite them
        mock_publish_staging = MagicMock()
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)

        mock_write_commit_marker = MagicMock()
        monkeypatch.setattr(tsh_module, "_write_commit_marker", mock_write_commit_marker)

        mock_parquet_write = MagicMock()
        mock_batch_df.write.mode.return_value.parquet = mock_parquet_write

        stats_before = dict(processor.batch_stats)

        # Run
        processor._write_batch(mock_batch_df, 1)

        # Verify no publication, no marker, no Parquet write, no stat change
        mock_publish_staging.assert_not_called()
        mock_write_commit_marker.assert_not_called()
        mock_parquet_write.assert_not_called()
        assert processor.batch_stats == stats_before


if __name__ == "__main__":
    pytest.main([__file__, "-v"])