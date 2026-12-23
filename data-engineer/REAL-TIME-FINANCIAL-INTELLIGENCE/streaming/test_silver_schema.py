#!/usr/bin/env python3
"""
Regression tests for Silver schema cleanup (batch_id exclusion).

Verifies the Silver column-selection contract excludes
record, error_reason, and batch_id.
"""

import pytest
import inspect


class TestSilverSchemaCleanup:
    """Regression tests for Silver schema cleanup."""

    def test_get_silver_columns_excludes_record_error_reason_batch_id(self, tsh_module):
        """Verify get_silver_columns excludes record, error_reason, and batch_id."""

        # Simulate the columns that would be present in valid_batch
        test_columns = [
            "event_id", "transaction_id", "customer_id", "event_time", "ingested_at",
            "amount", "currency", "merchant_category", "city", "channel",
            "transaction_type", "record", "error_reason", "batch_id"
        ]

        result = tsh_module.get_silver_columns(test_columns)

        # Excluded columns must be absent
        assert "record" not in result, f"'record' must be excluded. Got: {result}"
        assert "error_reason" not in result, f"'error_reason' must be excluded. Got: {result}"
        assert "batch_id" not in result, f"'batch_id' must be excluded. Got: {result}"

        # Expected transaction columns must be present
        expected = {
            "event_id", "transaction_id", "customer_id", "event_time", "ingested_at",
            "amount", "currency", "merchant_category", "city", "channel",
            "transaction_type"
        }
        assert set(result) == expected, \
            f"Silver columns mismatch. Expected {expected}, got {set(result)}"

    def test_get_silver_columns_preserves_order(self, tsh_module):
        """Verify get_silver_columns preserves original column order."""

        test_columns = ["a", "record", "b", "error_reason", "c", "batch_id", "d"]
        result = tsh_module.get_silver_columns(test_columns)

        # Order of non-excluded columns must be preserved
        assert result == ["a", "b", "c", "d"], f"Order not preserved. Got: {result}"

    def test_get_silver_columns_handles_empty_exclusion(self, tsh_module):
        """Verify get_silver_columns works when no excluded columns present."""

        test_columns = ["col1", "col2", "col3"]
        result = tsh_module.get_silver_columns(test_columns)

        assert result == ["col1", "col2", "col3"], f"Got: {result}"

    def test_batch_path_uses_hive_partition_format(self, tsh_module):
        """Verify batch_path = f"batch_id={batch_id}" directory format is preserved."""

        source = inspect.getsource(
            tsh_module.TransactionStreamProcessor._write_batch
        )
        assert 'batch_path = f"batch_id={batch_id}"' in source or \
               "batch_path = f'batch_id={batch_id}'" in source, \
            "batch_path must use Hive partition format batch_id={batch_id}"

    def test_silver_final_path_uses_batch_path(self, tsh_module):
        """Verify Silver final path constructs via batch_path variable."""

        source = inspect.getsource(
            tsh_module.TransactionStreamProcessor._write_batch
        )
        # Silver path should use the batch_path variable
        assert '"silver": f"{HDFS_BASE}/silver/transactions/{batch_path}"' in source or \
               "'silver': f\"{HDFS_BASE}/silver/transactions/{batch_path}\"" in source, \
            "Silver output path must use batch_path variable"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])