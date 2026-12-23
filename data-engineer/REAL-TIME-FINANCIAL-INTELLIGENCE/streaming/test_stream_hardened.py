#!/usr/bin/env python3
"""
Hardened test runner for transaction_stream_hardened.py with enhanced
resume mode validation to reject malformed commits, orphan output directories,
and staging artifacts.

This version complements the existing test_hardened_stream.py but provides
additional validation coverage for edge cases that might be missed in standard
resume mode tests.
"""

import json
import logging
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest


# Import necessary modules
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Note: This file is meant to be imported alongside test_hardened_stream.py
# and provides additional validation functions and tests.

# Validation functions for hardened resume mode checks

def _validate_commits_structure(commits_dir: str, committed_batch_ids: list):
    """Validate commits/ directory contains only expected batch_id entries.

    Args:
        commits_dir: Path to commits directory
        committed_batch_ids: List of expected batch IDs from markers

    Raises:
        RuntimeError: If commits/ contains malformed or unexpected entries
    """
    if not os.path.exists(commits_dir):
        return

    import re
    BATCH_ID_PATTERN = re.compile(r"^batch_id=(0|[1-9]\d*)$")

    for entry in os.listdir(commits_dir):
        # Must be an actual directory
        entry_path = os.path.join(commits_dir, entry)
        if not os.path.isdir(entry_path):
            raise RuntimeError(
                f"Resume mode: batch_id entry is not a directory in commits/: {entry!r}. "
                f"Expected a directory matching 'batch_id=<non-negative integer>'."
            )

        # Must match exact canonical pattern: batch_id=0 or batch_id=1,2,3... (no leading zeros)
        if not BATCH_ID_PATTERN.fullmatch(entry):
            raise RuntimeError(
                f"Resume mode: malformed batch_id entry in commits/: {entry!r}. "
                f"Expected pattern 'batch_id=<non-negative integer>' (e.g., batch_id=0, batch_id=1, batch_id=10)."
            )

        try:
            batch_id = int(entry.split("=")[1])
        except (ValueError, IndexError) as exc:
            raise RuntimeError(
                f"Resume mode: malformed batch_id entry in commits/: {entry!r}. {exc}"
            )

        # Reject negative batch IDs (should not happen with pattern but defense in depth)
        if batch_id < 0:
            raise RuntimeError(
                f"Resume mode: malformed batch_id entry in commits/: {entry!r}. "
                f"Batch ID must be non-negative."
            )

        # Verify this batch_id is in our committed list
        if batch_id not in committed_batch_ids:
            raise RuntimeError(
                f"Resume mode: orphan batch_id entry in commits/: {entry!r}. "
                f"Batch ID {batch_id} is not present in any commit marker."
            )


def _validate_output_layers_consistency(base: str, committed_batch_ids: list):
    """Validate output layer directories contain exactly the committed batch IDs.

    Args:
        base: Test output base directory
        committed_batch_ids: List of expected batch IDs from markers

    Raises:
        RuntimeError: If layer directories contain missing or orphan batch IDs
    """
    for layer in ("bronze", "silver", "quarantine"):
        layer_base = f"{base}/{layer}/transactions"
        if not os.path.exists(layer_base):
            # Empty layer directory is acceptable (means no batches have been written yet)
            continue

        # Collect actual batch IDs found in this layer
        actual_batch_ids = []
        for entry in os.listdir(layer_base):
            if entry.startswith("batch_id="):
                try:
                    batch_id = int(entry.split("=")[1])
                    actual_batch_ids.append(batch_id)
                except (ValueError, IndexError):
                    # Skip malformed entries but don't fail - they'll be caught in commits/ validation
                    continue

        # Find and report missing batch IDs
        expected_but_missing = set(committed_batch_ids) - set(actual_batch_ids)
        if expected_but_missing:
            raise RuntimeError(
                f"Resume mode: missing batch_id directories in {layer} layer. "
                f"Expected: {sorted(expected_but_missing)}, but not found."
            )

        # Find and report orphan batch IDs (in layer but not committed)
        actual_but_not_committed = set(actual_batch_ids) - set(committed_batch_ids)
        if actual_but_not_committed:
            raise RuntimeError(
                f"Resume mode: orphan batch_id directories found in {layer} layer. "
                f"Unexpected: {sorted(actual_but_not_committed)}. "
                f"These directories are not present in any commit marker."
            )


def _list_batch_dirs_local(commits_dir: str) -> list:
    """
    List batch_id=* directories under a commits directory (local filesystem only).

    Returns a list of batch IDs as integers. Only accepts entries that are actual
    directories with valid, non-negative integer batch IDs matching the exact
    pattern 'batch_id=<non-negative integer>' (no leading zeros except for 0).
    Staging artifacts and malformed entries are rejected by the caller's
    structural validation; this function only discovers valid candidates.
    """
    if not os.path.exists(commits_dir):
        return []

    import re
    BATCH_ID_PATTERN = re.compile(r"^batch_id=(0|[1-9]\d*)$")

    batch_dirs = []
    for entry in os.listdir(commits_dir):
        # Only accept entries that match the exact batch_id pattern
        if not BATCH_ID_PATTERN.fullmatch(entry):
            continue

        # Must be a directory, not a file
        entry_path = os.path.join(commits_dir, entry)
        if not os.path.isdir(entry_path):
            continue

        try:
            batch_id = int(entry.split("=")[1])
            if batch_id >= 0:
                batch_dirs.append(batch_id)
        except (ValueError, IndexError):
            continue

    return batch_dirs


def _scan_for_staging_artifacts(directory: str, path_description: str):
    """Scan a directory for leftover staging artifacts (directories starting with .).

    Args:
        directory: Directory to scan for staging artifacts
        path_description: Human-readable description of the directory being scanned

    Raises:
        RuntimeError: If any staging artifacts are found
    """
    if not os.path.exists(directory):
        return

    for entry in os.listdir(directory):
        # Staging artifacts start with a dot followed by the layer name and then .staging
        # Pattern: .{layer}.staging.{uuid} or similar
        if entry.startswith('.') and '.staging.' in entry:
            raise RuntimeError(
                f"Resume mode: leftover staging directory detected in {path_description}: {entry!r}. "
                f"Previous run may have failed and left incomplete artifacts."
            )

        # Also check subdirectories for staging artifacts (e.g., if directory has subdirectories)
        subdir_path = os.path.join(directory, entry)
        if os.path.isdir(subdir_path):
            _scan_for_staging_artifacts(subdir_path, f"{path_description}/{entry}")


def _validate_all_markers_hardened(base: str, logger) -> int:
    """Enhanced version of _validate_all_markers with stricter validation.

    Validates that commits/ directory structure is clean and output layer
    directories contain exactly the committed batch IDs with no orphans.

    Args:
        base: Test output base directory
        logger: Logger instance for logging messages

    Returns:
        int: Last committed batch_id

    Raises:
        RuntimeError: On any validation failure
    """
    commits_dir = f"{base}/commits"
    if not os.path.exists(commits_dir):
        raise RuntimeError(
            f"Resume mode requires an existing commits directory: {commits_dir!r}. "
            f"No previous batch was committed."
        )

    # Get batch IDs from existing commit markers by scanning the filesystem
    committed_batch_ids = []
    for bid in _list_batch_dirs_local(commits_dir):
        marker_path = f"{commits_dir}/batch_id={bid}"
        manifest_path = f"{marker_path.rstrip('/')}/manifest.json"
        if os.path.exists(manifest_path):
            try:
                with open(manifest_path, encoding="utf-8") as f:
                    manifest = json.load(f)
                if manifest.get("batch_id") == bid:
                    committed_batch_ids.append(bid)
            except (json.JSONDecodeError, KeyError):
                # Skip malformed markers but don't fail here - they'll be caught in original validation
                continue

    if not committed_batch_ids:
        raise RuntimeError(
            f"Resume mode requires at least one committed batch under "
            f"{commits_dir!r}. No valid commit markers found."
        )

    # VALIDATION 1: Check commits/ directory structure and reject malformed/orphan entries
    _validate_commits_structure(commits_dir, committed_batch_ids)

    # VALIDATION 2: Check that output layer directories contain exactly the committed batch IDs
    _validate_output_layers_consistency(base, committed_batch_ids)

    # VALIDATION 3: Scan for staging artifacts in commits/ directory
    _scan_for_staging_artifacts(commits_dir, f"{commits_dir} (commits directory)")

    # VALIDATION 4: Scan for staging artifacts in each output layer
    for layer in ("bronze", "silver", "quarantine"):
        layer_base = f"{base}/{layer}/transactions"
        _scan_for_staging_artifacts(layer_base, f"{layer} layer directory")

    # After all hardened validation passes, run the original validation logic
    # to maintain existing behavior for other edge cases
    from streaming.run_hardened_stream import _validate_all_markers as original_validate
    last_batch_id = original_validate(base, logger)

    # Verify that our hardened validations didn't miss anything
    if set(committed_batch_ids) != set(range(0, max(committed_batch_ids) + 1)):
        raise RuntimeError(
            f"Resume mode: batch sequence is incomplete. "
            f"Missing or orphan batch IDs not caught by hardened validation: "
            f"{set(range(0, max(committed_batch_ids) + 1)) - set(committed_batch_ids)}."
        )

    return last_batch_id


def _validate_commits_structure_exhaustive(commits_dir: str):
    """Exhaustive test for commits/ directory validation.

    This function is intended for pytest tests to verify the commits/
    directory validation logic.
    """
    # Test with empty commits directory
    temp_dir = "/tmp/test_commits_structure_empty"
    os.makedirs(temp_dir, exist_ok=True)
    try:
        _validate_commits_structure(temp_dir, [])
    except Exception as e:
        raise AssertionError(f"Empty commits directory should be valid: {e}")
    finally:
        import shutil
        shutil.rmtree(temp_dir, ignore_errors=True)

    # Test with valid batch_id entries
    temp_dir = "/tmp/test_commits_structure_valid"
    os.makedirs(temp_dir, exist_ok=True)
    try:
        _validate_commits_structure(temp_dir, [0, 1, 2])
    except Exception as e:
        raise AssertionError(f"Valid batch_id entries should pass validation: {e}")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)

    # Test with malformed batch_id entry (no = sign)
    temp_dir = "/tmp/test_commits_structure_malformed"
    os.makedirs(temp_dir, exist_ok=True)
    Path(temp_dir).joinpath("batch_id123").mkdir()
    try:
        _validate_commits_structure(temp_dir, [0])
        raise AssertionError("Malformed batch_id entry should have been rejected")
    except RuntimeError as e:
        if "unexpected entry" in str(e) or "malformed batch_id entry" in str(e):
            pass  # Expected
        else:
            raise AssertionError(f"Wrong error message for malformed batch_id: {e}")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)

    # Test with orphan batch_id entry
    temp_dir = "/tmp/test_commits_structure_orphan"
    os.makedirs(temp_dir, exist_ok=True)
    Path(temp_dir).joinpath("batch_id=5").mkdir()  # Batch 5 not in committed list
    try:
        _validate_commits_structure(temp_dir, [0, 1, 2])
        raise AssertionError("Orphan batch_id entry should have been rejected")
    except RuntimeError as e:
        if "orphan batch_id entry" in str(e):
            pass  # Expected
        else:
            raise AssertionError(f"Wrong error message for orphan batch_id: {e}")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)

    # Test with negative batch_id
    temp_dir = "/tmp/test_commits_structure_negative"
    os.makedirs(temp_dir, exist_ok=True)
    Path(temp_dir).joinpath("batch_id=-1").mkdir()
    try:
        _validate_commits_structure(temp_dir, [0, 1])
        raise AssertionError("Negative batch_id entry should have been rejected")
    except RuntimeError as e:
        if "Batch ID must be non-negative" in str(e):
            pass  # Expected
        else:
            raise AssertionError(f"Wrong error message for negative batch_id: {e}")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _validate_output_layers_consistency_exhaustive(base: str):
    """Exhaustive test for output layer validation.

    This function is intended for pytest tests to verify the output layer
    consistency validation logic.
    """
    # Test with empty layers (should be valid)
    temp_base = "/tmp/test_output_layers_empty"
    os.makedirs(temp_base, exist_ok=True)
    try:
        _validate_output_layers_consistency(temp_base, [0, 1, 2])
    except Exception as e:
        raise AssertionError(f"Empty layers should be valid: {e}")
    finally:
        import shutil
        shutil.rmtree(temp_base, ignore_errors=True)

    # Test with complete layer directories
    temp_base = "/tmp/test_output_layers_complete"
    os.makedirs(f"{temp_base}/bronze/transactions", exist_ok=True)
    os.makedirs(f"{temp_base}/silver/transactions", exist_ok=True)
    os.makedirs(f"{temp_base}/quarantine/transactions", exist_ok=True)
    try:
        Path(f"{temp_base}/bronze/transactions/batch_id=0").mkdir()
        Path(f"{temp_base}/silver/transactions/batch_id=0").mkdir()
        Path(f"{temp_base}/quarantine/transactions/batch_id=0").mkdir()
        Path(f"{temp_base}/bronze/transactions/batch_id=1").mkdir()
        Path(f"{temp_base}/silver/transactions/batch_id=1").mkdir()
        Path(f"{temp_base}/quarantine/transactions/batch_id=1").mkdir()
        Path(f"{temp_base}/bronze/transactions/batch_id=2").mkdir()
        Path(f"{temp_base}/silver/transactions/batch_id=2").mkdir()
        Path(f"{temp_base}/quarantine/transactions/batch_id=2").mkdir()

        _validate_output_layers_consistency(temp_base, [0, 1, 2])
    except Exception as e:
        raise AssertionError(f"Complete layers should be valid: {e}")
    finally:
        shutil.rmtree(temp_base, ignore_errors=True)

    # Test with missing layer directory (should be valid)
    # When silver/quarantine layer directories don't exist at all, they should be skipped
    temp_base = "/tmp/test_output_layers_missing"
    os.makedirs(temp_base, exist_ok=True)
    os.makedirs(f"{temp_base}/bronze/transactions", exist_ok=True)
    try:
        Path(f"{temp_base}/bronze/transactions/batch_id=0").mkdir()
        # Only batch_id=0 committed, silver/quarantine don't exist -> should be valid
        _validate_output_layers_consistency(temp_base, [0])
    except Exception as e:
        raise AssertionError(f"Missing layer should be valid: {e}")
    finally:
        shutil.rmtree(temp_base, ignore_errors=True)

    # Test with orphan batch_id in layer (should fail)
    temp_base = "/tmp/test_output_layers_orphan"
    os.makedirs(temp_base, exist_ok=True)
    os.makedirs(f"{temp_base}/bronze/transactions", exist_ok=True)
    os.makedirs(f"{temp_base}/silver/transactions", exist_ok=True)
    os.makedirs(f"{temp_base}/quarantine/transactions", exist_ok=True)
    Path(f"{temp_base}/bronze/transactions/batch_id=0").mkdir()
    Path(f"{temp_base}/silver/transactions/batch_id=0").mkdir()
    Path(f"{temp_base}/quarantine/transactions/batch_id=0").mkdir()
    Path(f"{temp_base}/bronze/transactions/batch_id=99").mkdir()  # Orphan: not in committed list
    Path(f"{temp_base}/silver/transactions/batch_id=99").mkdir()
    Path(f"{temp_base}/quarantine/transactions/batch_id=99").mkdir()
    try:
        _validate_output_layers_consistency(temp_base, [0])  # Only batch_id=0 committed
        raise AssertionError("Orphan batch_id should have been rejected")
    except RuntimeError as e:
        if "orphan batch_id directories found" in str(e):
            pass  # Expected
        else:
            raise AssertionError(f"Wrong error message for orphan batch_id: {e}")
    finally:
        shutil.rmtree(temp_base, ignore_errors=True)

    # Test with missing batch_id in layer (should fail)
    temp_base = "/tmp/test_output_layers_missing"
    os.makedirs(temp_base, exist_ok=True)
    os.makedirs(f"{temp_base}/bronze/transactions", exist_ok=True)
    Path(f"{temp_base}/bronze/transactions/batch_id=0").mkdir()
    try:
        _validate_output_layers_consistency(temp_base, [0, 1])  # Missing batch_id=1
        raise AssertionError("Missing batch_id should have been rejected")
    except RuntimeError as e:
        if "missing batch_id directories" in str(e):
            pass  # Expected
        else:
            raise AssertionError(f"Wrong error message for missing batch_id: {e}")
    finally:
        shutil.rmtree(temp_base, ignore_errors=True)


def _scan_for_staging_artifacts_exhaustive():
    """Exhaustive test for staging artifact detection.

    This function is intended for pytest tests to verify the staging artifact
    detection logic.
    """
    import tempfile
    import shutil

    # Test with directory containing valid staging artifact (should fail)
    with tempfile.TemporaryDirectory() as temp_dir:
        staging_path = os.path.join(temp_dir, ".bronze.staging.abc123")
        os.makedirs(staging_path)
        try:
            _scan_for_staging_artifacts(temp_dir, "test directory")
            raise AssertionError("Staging artifact should have been detected")
        except RuntimeError as e:
            if "leftover staging directory detected" in str(e):
                pass  # Expected
            else:
                raise AssertionError(f"Wrong error message for staging artifact: {e}")

    # Test with directory containing invalid staging artifact (should pass)
    with tempfile.TemporaryDirectory() as temp_dir:
        # This should NOT be detected as a staging artifact (missing .staging pattern)
        invalid_path = os.path.join(temp_dir, ".invalid")
        os.makedirs(invalid_path)
        _scan_for_staging_artifacts(temp_dir, "test directory")  # Should pass

    # Test with nested directories
    with tempfile.TemporaryDirectory() as temp_dir:
        sub1_path = os.path.join(temp_dir, "subdir1")
        os.makedirs(sub1_path)
        sub2_path = os.path.join(sub1_path, "subdir2")
        os.makedirs(sub2_path)
        staging_path = os.path.join(sub2_path, ".silver.staging.xyz456")
        os.makedirs(staging_path)
        try:
            _scan_for_staging_artifacts(temp_dir, "test directory with nesting")
            raise AssertionError("Nested staging artifact should have been detected")
        except RuntimeError as e:
            if "leftover staging directory detected" in str(e):
                pass  # Expected
            else:
                raise AssertionError(f"Wrong error message for nested staging artifact: {e}")


# =============================================================================
# Regression Tests for Batch ID Discovery Beyond 1000
# =============================================================================


class TestBatchIdDiscoveryRegression:
    """Tests that exercise the actual _validate_all_markers_hardened function
    to verify batch ID discovery works beyond the old hard-coded limit of 1000.
    """

    @pytest.fixture
    def mock_logger(self):
        """Provide a mock logger."""
        import logging
        return logging.getLogger("TestRunner")

    @pytest.fixture(autouse=True)
    def mock_original_validate(self, monkeypatch, ths_module):
        """Mock the original _validate_all_markers to avoid HDFS dependencies.
        The original validation uses _list_batch_dirs which calls HDFS commands.
        We mock it to return the committed batch IDs we set up in the test.
        """
        # Store the committed batch IDs for the mock to use
        self._mock_committed_batches = []

        def mock_validate_all_markers(base, logger):
            # Return the max committed batch ID
            if not self._mock_committed_batches:
                raise RuntimeError("No committed batches")
            return max(self._mock_committed_batches)

        monkeypatch.setattr(ths_module, "_validate_all_markers", mock_validate_all_markers)
        yield
        # Cleanup
        self._mock_committed_batches = []

    def _create_test_batch(self, base: str, bid: int):
        """Helper to create a valid batch commit marker and layer directories."""
        commits_dir = f"{base}/commits"
        os.makedirs(commits_dir, exist_ok=True)

        marker_path = f"{commits_dir}/batch_id={bid}"
        os.makedirs(marker_path, exist_ok=True)

        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = f"{base}/{layer}/transactions/batch_id={bid}"
            os.makedirs(layer_dir, exist_ok=True)

        manifest = {
            "batch_id": bid,
            "generated_at": "2026-11-06T00:00:00+00:00",
            "total_count": 2,
            "valid_count": 2,
            "invalid_count": 0,
            "published_paths": {
                "bronze": f"{base}/bronze/transactions/batch_id={bid}",
                "silver": f"{base}/silver/transactions/batch_id={bid}",
                "quarantine": f"{base}/quarantine/transactions/batch_id={bid}",
            },
        }
        with open(f"{marker_path}/manifest.json", "w") as f:
            json.dump(manifest, f)

    def _create_test_sequence(self, base: str, max_bid: int):
        """Helper to create a contiguous sequence of batches from 0 to max_bid."""
        for bid in range(max_bid + 1):
            self._create_test_batch(base, bid)

    def test_batch_id_999(self, mock_logger, mock_original_validate):
        """Test valid committed batch with ID 999 (requires contiguous sequence from 0)."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 999)
            self._mock_committed_batches = list(range(1000))  # 0..999
            result = _validate_all_markers_hardened(base, mock_logger)
            assert result == 999, f"Expected 999, got {result}"

    def test_batch_id_1000(self, mock_logger, mock_original_validate):
        """Test valid committed batch with ID 1000 (requires contiguous sequence from 0)."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 1000)
            self._mock_committed_batches = list(range(1001))  # 0..1000
            result = _validate_all_markers_hardened(base, mock_logger)
            assert result == 1000, f"Expected 1000, got {result}"

    def test_batch_id_above_1000(self, mock_logger, mock_original_validate):
        """Test valid committed batch with ID greater than 1000 (requires contiguous sequence from 0)."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 1500)
            self._mock_committed_batches = list(range(1501))  # 0..1500
            result = _validate_all_markers_hardened(base, mock_logger)
            assert result == 1500, f"Expected 1500, got {result}"

    def test_sequence_crossing_1000(self, mock_logger, mock_original_validate):
        """Test contiguous sequence that crosses the previous boundary (0 through 1001)."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 1001)
            self._mock_committed_batches = list(range(1002))  # 0..1001
            result = _validate_all_markers_hardened(base, mock_logger)
            assert result == 1001, f"Expected 1001, got {result}"

    def test_missing_batch_id_above_1000(self, mock_logger, mock_original_validate):
        """Test missing batch ID in a sequence above 1000 must be rejected."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            # Create contiguous sequence from 0 to 1000, then add 1002 (missing 1001)
            self._create_test_sequence(base, 1000)
            self._create_test_batch(base, 1002)
            self._mock_committed_batches = list(range(1001)) + [1002]  # 0..1000, 1002 (missing 1001)
            try:
                _validate_all_markers_hardened(base, mock_logger)
                raise AssertionError("Missing batch ID should have been rejected")
            except RuntimeError as e:
                assert "batch sequence is incomplete" in str(e)
                assert "1001" in str(e)

    def test_malformed_batch_dir_name(self, mock_logger, mock_original_validate):
        """Test malformed batch directory name must be rejected."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 0)  # Creates batch_id=0
            self._mock_committed_batches = [0]
            # Add malformed batch directory in commits/
            commits_dir = f"{base}/commits"
            os.makedirs(f"{commits_dir}/batch_id123", exist_ok=True)
            try:
                _validate_all_markers_hardened(base, mock_logger)
                raise AssertionError("Malformed batch directory name should have been rejected")
            except RuntimeError as e:
                assert "malformed batch_id entry in commits/" in str(e) or "unexpected entry in commits/" in str(e)

    def test_batch_id_leading_zero_rejected(self, mock_logger, mock_original_validate):
        """Test batch_id=01 (leading zero) must be rejected."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 0)  # Creates batch_id=0
            self._mock_committed_batches = [0]
            # Add batch_id with leading zero
            commits_dir = f"{base}/commits"
            os.makedirs(f"{commits_dir}/batch_id=01", exist_ok=True)
            try:
                _validate_all_markers_hardened(base, mock_logger)
                raise AssertionError("batch_id=01 (leading zero) should have been rejected")
            except RuntimeError as e:
                assert "malformed batch_id entry in commits/" in str(e)

    def test_batch_id_plus_sign_rejected(self, mock_logger, mock_original_validate):
        """Test batch_id=+1 (plus sign) must be rejected."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 0)  # Creates batch_id=0
            self._mock_committed_batches = [0]
            # Add batch_id with plus sign
            commits_dir = f"{base}/commits"
            os.makedirs(f"{commits_dir}/batch_id=+1", exist_ok=True)
            try:
                _validate_all_markers_hardened(base, mock_logger)
                raise AssertionError("batch_id=+1 (plus sign) should have been rejected")
            except RuntimeError as e:
                assert "malformed batch_id entry in commits/" in str(e)

    def test_batch_id_regular_file_rejected(self, mock_logger, mock_original_validate):
        """Test batch_id=N that is a regular file (not a directory) must be rejected."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            self._create_test_sequence(base, 0)  # Creates batch_id=0
            self._mock_committed_batches = [0]
            # Add a regular file named batch_id=1
            commits_dir = f"{base}/commits"
            with open(f"{commits_dir}/batch_id=1", "w") as f:
                f.write("not a directory")
            try:
                _validate_all_markers_hardened(base, mock_logger)
                raise AssertionError("batch_id=1 as regular file should have been rejected")
            except RuntimeError as e:
                assert "not a directory" in str(e)


if __name__ == "__main__":
    # Run the exhaustive tests when this module is run directly
    print("Running exhaustive validation tests...")

    # Test commits structure validation
    print("Testing commits structure validation...")
    _validate_commits_structure_exhaustive("/tmp/test_commits_structure_valid")

    # Test output layer consistency validation
    print("Testing output layer consistency validation...")
    _validate_output_layers_consistency_exhaustive("/tmp/test_output_layers_complete")

    # Test staging artifact detection
    print("Testing staging artifact detection...")
    _scan_for_staging_artifacts_exhaustive()

    print("\nAll exhaustive tests passed!")
    print("\nNote: Regression tests for batch ID discovery beyond 1000")
    print("are implemented as pytest tests in TestBatchIdDiscoveryRegression class.")
    print("Run with: pytest streaming/test_stream_hardened.py::TestBatchIdDiscoveryRegression -v")