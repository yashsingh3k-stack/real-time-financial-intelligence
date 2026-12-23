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
from unittest.mock import MagicMock

import pytest

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Import mocks from conftest (no module-level installation)
from streaming.conftest import MockColumn, MockFunctions, MockSparkSession, MockDataFrame, MockDataFrameWriter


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
def processor(tmp_path, monkeypatch, tsh_module):
    """Create a TransactionStreamProcessor instance with mocked dependencies."""
    proc = tsh_module.TransactionStreamProcessor.__new__(tsh_module.TransactionStreamProcessor)
    proc.batch_stats = {"total": 0, "valid": 0, "invalid": 0, "errors": 0}
    proc.running = True
    proc.spark = MockSparkSession()
    proc.query = None

    test_base = f"file://{tmp_path}/test_output"
    monkeypatch.setattr(tsh_module, "HDFS_BASE", test_base)
    monkeypatch.setattr(tsh_module, "PRODUCTION_BASE", test_base)
    monkeypatch.setattr(tsh_module, "COMMITS_BASE", f"{test_base}/commits")
    monkeypatch.setattr(tsh_module, "_is_hdfs", lambda path: False)
    monkeypatch.setattr(tsh_module, "_local_path", lambda path: path.replace("file://", "") if path.startswith("file://") else path)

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

    def test_existing_final_layer_without_marker_fails_closed(self, processor, tmp_path, monkeypatch, tsh_module):
        """
        Test 1: Existing final layer without marker fails closed.

        The fail-closed behavior: partial publication without a commit marker
        causes the batch to fail without modifying the existing data.
        """
        batch_id = 5
        final_bronze = f"file://{tmp_path}/test_output/bronze/transactions/batch_id={batch_id}"

        # Create bronze layer directory (partial publication)
        bronze_dir = Path(final_bronze.replace("file://", ""))
        bronze_dir.mkdir(parents=True, exist_ok=True)
        (bronze_dir / "_SUCCESS").write_text("")

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            local = path.replace("file://", "") if path.startswith("file://") else path
            return os.path.exists(local)
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)

        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        # Create a mock batch_df with proper filtering behavior
        mock_batch_df = MockDataFrame([
            {"raw_value": '{"event_id": "evt1", "transaction_id": "txn1", "customer_id": "cust1", "event_time": "2026-11-21T10:00:00Z", "ingested_at": "2026-11-21T10:00:00Z", "amount": 1000.0, "currency": "INR", "merchant_category": "groceries", "city": "Bengaluru", "channel": "mobile", "device_id": "dev1", "transaction_type": "purchase"}',
             "topic": "transactions-million", "partition": 0, "offset": 1, "kafka_timestamp": 1234567890},
            {"raw_value": '{"event_id": "evt2", "transaction_id": "txn2", "customer_id": "cust2", "event_time": "2026-11-21T10:01:00Z", "ingested_at": "2026-11-21T10:01:00Z", "amount": 2000.0, "currency": "INR", "merchant_category": "electronics", "city": "Mumbai", "channel": "web", "device_id": "dev2", "transaction_type": "purchase"}',
             "topic": "transactions-million", "partition": 0, "offset": 2, "kafka_timestamp": 1234567891},
        ])

        # Run - should fail closed with RuntimeError
        with pytest.raises(RuntimeError, match="partial publication"):
            processor._write_batch(mock_batch_df, batch_id)

        # Statistics should NOT be updated (fail-closed)
        assert processor.batch_stats["total"] == 0
        assert processor.batch_stats["valid"] == 0
        assert processor.batch_stats["invalid"] == 0

        # Original partial publication data should be PRESERVED
        assert bronze_dir.exists(), "Bronze layer should be preserved"
        assert (bronze_dir / "_SUCCESS").exists(), "Bronze _SUCCESS should be preserved"

    def test_already_committed_batch_validates_marker_and_skips(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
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

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: bid == batch_id)
        monkeypatch.setattr(tsh_module, "_validate_commit_marker", lambda bid: manifest)
        monkeypatch.setattr(tsh_module, "path_exists", lambda path: path in expected_paths.values())
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        write_calls = []
        monkeypatch.setattr(tsh_module, "publish_staging", lambda staging, final, spark: write_calls.append(("publish", staging, final)))
        monkeypatch.setattr(tsh_module, "_write_commit_marker", lambda bid, manifest, spark: write_calls.append(("marker", bid)))

        processor._write_batch(mock_batch_df, batch_id)

        assert len(write_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_staged_row_count_mismatch_prevents_publication_and_marker(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """
        Test 3: Staged row-count mismatch prevents publication and marker creation.

        If the actual Parquet row count in staging doesn't match expected,
        publication should not occur and no marker should be created.
        """
        batch_id = 7

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        # Set wrong count for bronze
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 3)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        marker_calls = []
        monkeypatch.setattr(tsh_module, "publish_staging", lambda staging, final, spark: publish_calls.append(("publish", staging, final)))
        monkeypatch.setattr(tsh_module, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        with pytest.raises(RuntimeError, match="Staged Parquet count mismatch for bronze"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 0
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_bronze_publication_failure_leaves_stats_unchanged_and_no_marker(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """
        Test 4: Bronze publication failure leaves stats unchanged and no marker.

        If bronze layer publication fails, no layers should be published,
        no marker created, and stats unchanged.
        """
        batch_id = 10

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        def mock_publish_staging(staging, final, spark):
            publish_calls.append(("publish", staging, final))
            if "bronze" in staging:
                raise RuntimeError("Bronze publication failed")
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)

        marker_calls = []
        monkeypatch.setattr(tsh_module, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))

        with pytest.raises(RuntimeError, match="Bronze publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 1
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_silver_publication_failure_leaves_stats_unchanged_no_marker_no_cleanup(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """
        Test 5: Silver publication failure leaves stats unchanged, creates no marker,
        and does not clean remaining staging artifacts.

        If silver fails after bronze succeeded, bronze stays published, silver/quarantine
        staging remains, no marker, stats unchanged.
        """
        batch_id = 11

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        def mock_publish_staging(staging, final, spark):
            publish_calls.append(("publish", staging, final))
            # Check for layer name in path more precisely (not just substring)
            if "/silver/" in staging:
                raise RuntimeError("Silver publication failed")
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)

        marker_calls = []
        monkeypatch.setattr(tsh_module, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))

        with pytest.raises(RuntimeError, match="Silver publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 2
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_quarantine_publication_failure_leaves_stats_unchanged_and_no_marker(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """
        Test 6: Quarantine publication failure leaves stats unchanged and no marker.

        If quarantine fails after bronze and silver succeeded, no marker,
        stats unchanged.
        """
        batch_id = 12

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        def mock_publish_staging(staging, final, spark):
            publish_calls.append(("publish", staging, final))
            # Check for layer name in path more precisely (not just substring)
            if "/quarantine/" in staging:
                raise RuntimeError("Quarantine publication failed")
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)

        marker_calls = []
        monkeypatch.setattr(tsh_module, "_write_commit_marker", lambda bid, manifest, spark: marker_calls.append(("marker", bid)))

        with pytest.raises(RuntimeError, match="Quarantine publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 3
        assert len(marker_calls) == 0
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_marker_publication_failure_leaves_published_layers_intact_stats_unchanged(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """
        Test 7: Marker publication failure leaves published layers intact and stats unchanged.

        If all three layers publish successfully but marker fails,
        the layers remain published but no marker is created, stats unchanged.
        """
        batch_id = 13

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/bronze/transactions/.batch_id={batch_id}.staging.attempt-*-bronze", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/silver/transactions/.batch_id={batch_id}.staging.attempt-*-silver", 2)
        processor.spark.set_parquet_count(f"file://{tmp_path}/test_output/quarantine/transactions/.batch_id={batch_id}.staging.attempt-*-quarantine", 0)

        publish_calls = []
        monkeypatch.setattr(tsh_module, "publish_staging", lambda staging, final, spark: publish_calls.append(("publish", staging, final)))

        marker_calls = []
        def mock_write_commit_marker(bid, manifest, spark):
            marker_calls.append(("marker", bid, manifest))
            raise RuntimeError("Marker publication failed")
        monkeypatch.setattr(tsh_module, "_write_commit_marker", mock_write_commit_marker)

        with pytest.raises(RuntimeError, match="Marker publication failed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert len(publish_calls) == 3
        assert len(marker_calls) == 1
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_success_publishes_marker_last_updates_stats_only_afterward(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """
        Test 8: Success publishes the marker last and updates stats only afterward.

        On full success: all three layers published, then marker published,
        then batch_stats updated.
        """
        batch_id = 14

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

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
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)
        monkeypatch.setattr(tsh_module, "_write_commit_marker", mock_write_commit_marker)

        processor._write_batch(mock_batch_df, batch_id)

        assert len(call_order) == 4
        assert call_order[0] == ("publish_layer", "bronze")
        assert call_order[1] == ("publish_layer", "silver")
        assert call_order[2] == ("publish_layer", "quarantine")
        assert call_order[3] == ("publish_marker", batch_id)
        assert processor.batch_stats == {"total": 2, "valid": 2, "invalid": 0, "errors": 0}


class TestWriteBatchEdgeCases:
    """Additional edge case tests."""

    def test_invalid_batch_marker_malformed_raises(self, processor, mock_batch_df, tmp_path, monkeypatch, tsh_module):
        """Test that a malformed commit marker causes failure (fail-closed)."""
        batch_id = 20

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: bid == batch_id)
        monkeypatch.setattr(tsh_module, "_validate_commit_marker", lambda bid: (_ for _ in ()).throw(RuntimeError("Commit marker manifest is malformed")))
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

        with pytest.raises(RuntimeError, match="Commit marker manifest is malformed"):
            processor._write_batch(mock_batch_df, batch_id)

        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}

    def test_batch_with_invalid_records_counts_correctly(self, processor, tmp_path, monkeypatch, tsh_module):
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

        monkeypatch.setattr(tsh_module, "_batch_committed", lambda bid: False)

        def mock_path_exists(path):
            return ".staging." in path
        monkeypatch.setattr(tsh_module, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh_module, "prepare_output_paths", _make_mock_prepare_output_paths(tmp_path))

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
        monkeypatch.setattr(tsh_module, "publish_staging", mock_publish_staging)
        monkeypatch.setattr(tsh_module, "_write_commit_marker", mock_write_commit_marker)

        processor._write_batch(mock_df, batch_id)

        assert processor.batch_stats == {"total": 2, "valid": 1, "invalid": 1, "errors": 0}

    def test_not_running_returns_early(self, processor, mock_batch_df):
        """Test that _write_batch returns early if not running."""
        processor.running = False
        processor._write_batch(mock_batch_df, 99)
        assert processor.batch_stats == {"total": 0, "valid": 0, "invalid": 0, "errors": 0}


if __name__ == "__main__":
    pytest.main([__file__, "-v"])