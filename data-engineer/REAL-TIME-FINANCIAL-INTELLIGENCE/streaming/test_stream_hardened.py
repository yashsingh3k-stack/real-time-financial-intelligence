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

    for entry in os.listdir(commits_dir):
        # Reject entries that don't match batch_id=X pattern
        if not entry.startswith("batch_id="):
            raise RuntimeError(
                f"Resume mode: unexpected entry in commits/: {entry!r}. "
                f"Expected pattern 'batch_id=<non-negative integer>'."
            )

        try:
            batch_id = int(entry.split("=")[1])
            # Reject negative batch IDs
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

        except (ValueError, IndexError) as exc:
            raise RuntimeError(
                f"Resume mode: malformed batch_id entry in commits/: {entry!r}. {exc}"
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

    # Get batch IDs from existing commit markers (same as original)
    committed_batch_ids = []
    for bid in range(0, 1000):  # Reasonable upper bound
        marker_path = f"{commits_dir}/batch_id={bid}"
        if os.path.exists(marker_path):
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
    from streaming.test_hardened_stream import _validate_all_markers as original_validate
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

        _validate_output_layers_consistency(temp_base, [0, 1, 2])
    except Exception as e:
        raise AssertionError(f"Complete layers should be valid: {e}")
    finally:
        shutil.rmtree(temp_base, ignore_errors=True)

    # Test with missing layer directory (should be valid)
    temp_base = "/tmp/test_output_layers_missing"
    os.makedirs(temp_base, exist_ok=True)
    os.makedirs(f"{temp_base}/bronze/transactions", exist_ok=True)
    try:
        Path(f"{temp_base}/bronze/transactions/batch_id=0").mkdir()
        _validate_output_layers_consistency(temp_base, [0, 1])
    except Exception as e:
        raise AssertionError(f"Missing layer should be valid: {e}")
    finally:
        shutil.rmtree(temp_base, ignore_errors=True)

    # Test with orphan batch_id in layer (should fail)
    temp_base = "/tmp/test_output_layers_orphan"
    os.makedirs(temp_base, exist_ok=True)
    os.makedirs(f"{temp_base}/bronze/transactions", exist_ok=True)
    Path(f"{temp_base}/bronze/transactions/batch_id=0").mkdir()
    Path(f"{temp_base}/bronze/transactions/batch_id=99").mkdir()  # Orphan: not in committed list
    try:
        _validate_output_layers_consistency(temp_base, [0, 1])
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

    print("All tests passed!")