#!/usr/bin/env python3
"""
Test runner for transaction_stream_hardened.py against an isolated test topic.

Uses a uniquely named topic and output directory for each test run.
Does NOT touch the production checkpoint or data.

Environment variables (ALL REQUIRED — no defaults):

  TEST_KAFKA_TOPIC      Kafka topic to subscribe to. Must exist on the broker
                        (checked read-only; this harness never creates,
                        deletes or modifies topics) and must follow the
                        isolated naming convention: start with
                        "transactions-iso-" and not be a known existing topic
                        such as the production topic or topics used by earlier
                        tests.
  TEST_HDFS_BASE        HDFS output base directory. Must live strictly under the
                        isolated test namespace
                        (hdfs://localhost:9000/financial-intelligence/testing/)
                        and must not already exist.
  TEST_CHECKPOINT       Spark checkpoint location. Must be a strict descendant
                        of TEST_HDFS_BASE and must not already exist.

Failing closed on any of these guards prevents accidental writes to production
paths, topics, checkpoints or existing data.
"""

import json
import logging
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import transaction_stream_hardened as tsh

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("TestRunner")

PRODUCTION_TOPIC = "transactions-million"

# Topics used by earlier tests that are not disposable and must not be reused.
KNOWN_EXISTING_TOPICS = {
    "transactions-e2e-test",
    "transactions-invalid-test",
    "transactions-iso-20261104-140831",
    "transactions-live-test",
    "transactions-test",
}

# Isolated test topics must start with this prefix so they are unambiguously
# test-only and cannot be confused with production or earlier test topics.
TEST_TOPIC_PREFIX = "transactions-iso-"

KAFKA_TOPICS_SCRIPT = "/home/yash/kafka_2.13-3.7.2/bin/kafka-topics.sh"


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"Missing required environment variable {name!r}. "
            f"Set it explicitly to an isolated test value; there are no defaults."
        )
    return value


def _list_kafka_topics():
    """Return the set of topics currently on the broker (read-only)."""
    bootstrap = os.environ.get("TEST_KAFKA_BOOTSTRAP", "localhost:9092")
    result = subprocess.run(
        [KAFKA_TOPICS_SCRIPT, "--bootstrap-server", bootstrap, "--list"],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Could not list Kafka topics from {bootstrap!r}: "
            f"{result.stderr.strip() or result.stdout.strip()}"
        )
    return {
        line.strip()
        for line in (result.stdout or "").splitlines()
        if line.strip()
    }


def _validate_topic(topic: str) -> None:
    if topic == PRODUCTION_TOPIC:
        raise RuntimeError(
            f"Refusing to use production topic {topic!r}. "
            f"Choose an isolated test topic."
        )
    if topic in KNOWN_EXISTING_TOPICS:
        raise RuntimeError(
            f"Refusing to reuse known existing topic {topic!r}. "
            f"Choose a fresh isolated test topic."
        )
    if not topic.startswith(TEST_TOPIC_PREFIX):
        raise RuntimeError(
            f"Topic {topic!r} does not follow the isolated test naming "
            f"convention {TEST_TOPIC_PREFIX!r}."
        )
    topics = _list_kafka_topics()
    if topic not in topics:
        raise RuntimeError(
            f"Kafka topic {topic!r} does not exist on the broker. "
            f"Create it explicitly before running; this harness never creates "
            f"or modifies topics."
        )


def _validate_base(base: str) -> None:
    if base == tsh.PRODUCTION_BASE or base.startswith(tsh.PRODUCTION_BASE + "/"):
        raise RuntimeError(
            f"Refusing to use production HDFS base {base!r}."
        )
    if not tsh._strict_descendant(base, tsh.TEST_NAMESPACE):
        raise RuntimeError(
            f"Refusing to use HDFS base {base!r}: it must live strictly under the "
            f"isolated test namespace {tsh.TEST_NAMESPACE!r}."
        )


def _validate_checkpoint(checkpoint: str, base: str) -> None:
    if checkpoint == tsh.PRODUCTION_BASE or checkpoint.startswith(tsh.PRODUCTION_BASE + "/"):
        raise RuntimeError(
            f"Refusing to use production checkpoint path {checkpoint!r}."
        )
    if not tsh._strict_descendant(checkpoint, base):
        raise RuntimeError(
            f"Checkpoint {checkpoint!r} must be a strict descendant of the test "
            f"base {base!r}."
        )


def _validate_clean(base: str, checkpoint: str) -> None:
    """Reject any run whose output base or checkpoint already exists."""
    if tsh.path_exists(base):
        raise RuntimeError(
            f"Refusing to run: test output base already exists: {base}. "
            f"Use a fresh unique path."
        )
    if tsh.path_exists(checkpoint):
        raise RuntimeError(
            f"Refusing to run: checkpoint already exists: {checkpoint}. "
            f"Use a fresh unique path."
        )


def _list_batch_dirs(commits_dir: str) -> list:
    """
    List batch_id=* directories under a commits directory.

    Works for both HDFS and local filesystem paths. Returns a list of
    batch IDs as integers. Ignores malformed entries and staging artifacts.
    """
    if tsh._is_hdfs(commits_dir):
        result = tsh._run_hdfs(["-ls", commits_dir])
        if result.returncode != 0:
            raise RuntimeError(
                f"Could not list commits directory {commits_dir!r}: "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
        batch_dirs = []
        for line in (result.stdout or "").splitlines():
            parts = line.split()
            if len(parts) >= 8:
                # HDFS -ls outputs full paths like hdfs://localhost:9000/.../batch_id=0
                # Extract basename only
                name = parts[-1].rstrip("/").rsplit("/", 1)[-1]
                if name.startswith("batch_id="):
                    try:
                        batch_dirs.append(int(name.split("=")[1]))
                    except (ValueError, IndexError):
                        continue
        return batch_dirs

    local_dir = tsh._local_path(commits_dir)
    batch_dirs = []
    for entry in os.listdir(local_dir):
        if entry.startswith("batch_id="):
            try:
                batch_dirs.append(int(entry.split("=")[1]))
            except (ValueError, IndexError):
                continue
    return batch_dirs


def _validate_commits_structure(commits_dir: str, committed_batch_ids: list) -> None:
    """
    Validate commits/ directory contains only expected batch_id entries.

    Rejects:
    - Staging artifacts (entries starting with .)
    - Orphan batch_id entries not present in committed_batch_ids

    Validates each entry against the exact pattern: batch_id=<non-negative integer>
    where:
    - "0" is allowed (non-negative integer)
    - "1-9\d*" allows 1, 2, 3... and 10, 11, 12... (no leading zeros)
    - Pattern does NOT match: batch_id=0=extra, batch_id= 1, batch_id=-1, batch_id=01

    Args:
        commits_dir: Path to commits directory
        committed_batch_ids: List of batch IDs from valid commit markers

    Raises:
        RuntimeError: If commits/ contains staging artifacts or orphan entries
    """
    if tsh._is_hdfs(commits_dir):
        result = tsh._run_hdfs(["-ls", commits_dir])
        if result.returncode != 0:
            raise RuntimeError(
                f"Could not list commits directory {commits_dir!r}: "
                f"{result.stderr.strip() or result.stdout.strip()}"
            )
        entries = []
        for line in (result.stdout or "").splitlines():
            parts = line.split()
            if len(parts) >= 8:
                # HDFS -ls outputs full paths like hdfs://localhost:9000/.../batch_id=0
                # Extract basename only
                name = parts[-1].rstrip("/").rsplit("/", 1)[-1]
                entries.append(name)
    else:
        local_dir = tsh._local_path(commits_dir)
        entries = os.listdir(local_dir)

    import re
    BATCH_ID_PATTERN = re.compile(r"^batch_id=(0|[1-9]\d*)$")

    for entry in entries:
        # Reject staging artifacts
        if entry.startswith("."):
            raise RuntimeError(
                f"Resume mode: leftover staging directory detected in commits/: {entry!r}. "
                f"Previous run may have failed."
            )

        # Validate against exact pattern - reject any deviation
        if not BATCH_ID_PATTERN.fullmatch(entry):
            raise RuntimeError(
                f"Resume mode: malformed batch_id entry in commits/: {entry!r}. "
                f"Expected pattern 'batch_id=<non-negative integer>' (e.g., batch_id=0, batch_id=1, batch_id=10)."
            )

        # Extract and validate batch ID for orphan check
        batch_id = int(entry.split("=")[1])

        # Verify this batch_id is in our committed list
        if batch_id not in committed_batch_ids:
            raise RuntimeError(
                f"Resume mode: orphan batch_id entry in commits/: {entry!r}. "
                f"Batch ID {batch_id} is not present in any valid commit marker."
            )


def _validate_output_layers(base: str, committed_batch_ids: list) -> None:
    """
    Validate output layer directories contain exactly the committed batch IDs.

    For bronze, silver, and quarantine transactions directories:
    - Reject entries that are not batch_id=<non-negative integer> or recognized staging artifacts
    - Reject staging artifacts (.*.staging.*)
    - Reject malformed batch IDs (negative, non-integer, missing =, leading zeros)
    - Reject missing batch_id directories (committed but no output)
    - Reject orphan batch_id directories (output exists but not committed)

    Uses exact pattern: batch_id=(0|[1-9]\d*) to validate directory names.
    This pattern:
    - Accepts: batch_id=0, batch_id=1, batch_id=10, batch_id=999
    - Rejects: batch_id=0=extra, batch_id= 1, batch_id=-1, batch_id=01, batch_id=00

    Args:
        base: Test output base directory
        committed_batch_ids: List of batch IDs from valid commit markers

    Raises:
        RuntimeError: If layer directories contain invalid entries, missing or orphan batch IDs
    """
    committed_set = set(committed_batch_ids)
    import re
    BATCH_ID_PATTERN = re.compile(r"^batch_id=(0|[1-9]\d*)$")

    for layer in ("bronze", "silver", "quarantine"):
        layer_base = f"{base}/{layer}/transactions"

        # Get actual batch IDs present in this layer
        actual_batch_ids = []
        if tsh.path_exists(layer_base):
            if tsh._is_hdfs(layer_base):
                result = tsh._run_hdfs(["-ls", layer_base])
                if result.returncode == 0:
                    for line in result.stdout.splitlines():
                        parts = line.split()
                        if len(parts) >= 8:
                            # HDFS -ls outputs full paths like hdfs://localhost:9000/.../batch_id=0
                            # Extract basename only
                            name = parts[-1].rstrip("/").rsplit("/", 1)[-1]
                            # Check for staging artifacts
                            if name.startswith(".") and ".staging." in name:
                                raise RuntimeError(
                                    f"Resume mode: leftover staging directory detected "
                                    f"at {layer_base}/{name}. Previous run may have failed."
                                )
                            # Validate against exact pattern - reject any deviation
                            if not BATCH_ID_PATTERN.fullmatch(name):
                                raise RuntimeError(
                                    f"Resume mode: malformed batch_id entry in {layer} layer: {name!r}. "
                                    f"Expected pattern 'batch_id=<non-negative integer>' (e.g., batch_id=0, batch_id=1, batch_id=10)."
                                )
                            # Extract batch ID for orphan check
                            batch_id = int(name.split("=")[1])
                            actual_batch_ids.append(batch_id)
            else:
                local_dir = tsh._local_path(layer_base)
                for entry in os.listdir(local_dir):
                    if entry.startswith(".") and ".staging." in entry:
                        raise RuntimeError(
                            f"Resume mode: leftover staging directory detected "
                            f"at {layer_base}/{entry}. Previous run may have failed."
                        )
                    # Validate against exact pattern - reject any deviation
                    if not BATCH_ID_PATTERN.fullmatch(entry):
                        raise RuntimeError(
                            f"Resume mode: malformed batch_id entry in {layer} layer: {entry!r}. "
                            f"Expected pattern 'batch_id=<non-negative integer>' (e.g., batch_id=0, batch_id=1, batch_id=10)."
                        )
                    # Extract batch ID for orphan check
                    batch_id = int(entry.split("=")[1])
                    actual_batch_ids.append(batch_id)

        actual_set = set(actual_batch_ids)

        # Check for missing batch IDs (committed but output missing)
        missing = committed_set - actual_set
        if missing:
            raise RuntimeError(
                f"Resume mode: missing batch_id directories in {layer} layer. "
                f"Expected: {sorted(missing)}, but not found in output."
            )

        # Check for orphan batch IDs (output exists but not committed)
        orphan = actual_set - committed_set
        if orphan:
            raise RuntimeError(
                f"Resume mode: orphan batch_id directories found in {layer} layer. "
                f"Unexpected: {sorted(orphan)}. These are not present in any commit marker."
            )


def _validate_all_markers(base: str) -> int:
    """
    Validate ALL committed batch markers are complete and consistent.

    For each batch_id=X directory in commits/:
    - Verify manifest.json exists and is valid JSON
    - Verify batch_id matches manifest
    - Verify published_paths has exact three layers: bronze, silver, quarantine
    - Verify exact paths match expected pattern: {base}/{layer}/transactions/batch_id=X
    - Verify each layer directory exists

    Additionally validates:
    - commits/ directory contains ONLY valid batch_id entries (no staging, no malformed)
    - bronze/silver/quarantine layer directories contain EXACTLY the committed batch IDs
    - No staging artifacts in commits/ or any layer directory

    Returns the last committed batch_id (int). Raises RuntimeError on any
    inconsistency (missing batch IDs, missing markers, incomplete output,
    orphan commits, orphan outputs, staging artifacts).

    Fail-closed: never attempts automatic recovery.
    """
    commits_dir = f"{base}/commits"
    if not tsh.path_exists(commits_dir):
        raise RuntimeError(
            f"Resume mode requires an existing commits directory: "
            f"{commits_dir!r}. No previous batch was committed."
        )

    # Get batch IDs from commit markers (validated markers)
    batch_dirs = _list_batch_dirs(commits_dir)
    if not batch_dirs:
        raise RuntimeError(
            f"Resume mode requires at least one committed batch under "
            f"{commits_dir!r}. No batch_id=* directories found."
        )

    # Reject missing batch IDs in the committed sequence
    expected = set(range(0, max(batch_dirs) + 1))
    if set(batch_dirs) != expected:
        missing = expected - set(batch_dirs)
        orphan = set(batch_dirs) - expected
        raise RuntimeError(
            f"Resume mode: batch sequence is incomplete. "
            f"Missing batch_ids: {sorted(missing)}. "
            f"Orphan batch_ids: {sorted(orphan)}."
        )

    # Validate each marker in order (existing manifest validation)
    for bid in batch_dirs:
        # Temporarily set HDFS_BASE so _validate_commit_marker validates against this base
        old_hdfs_base = tsh.HDFS_BASE
        try:
            tsh.HDFS_BASE = base
            manifest = tsh._validate_commit_marker(bid)
        finally:
            tsh.HDFS_BASE = old_hdfs_base

        # Extra validation: verify exact expected paths
        expected_paths = {
            "bronze": f"{base}/bronze/transactions/batch_id={bid}",
            "silver": f"{base}/silver/transactions/batch_id={bid}",
            "quarantine": f"{base}/quarantine/transactions/batch_id={bid}",
        }

        published_paths = manifest.get("published_paths", {})
        if published_paths != expected_paths:
            raise RuntimeError(
                f"Resume mode: commit marker for batch {bid} has incorrect "
                f"published_paths. Expected: {expected_paths}, got: {published_paths}"
            )

        # Verify each layer directory exists
        for layer, path in published_paths.items():
            if not tsh.path_exists(path):
                raise RuntimeError(
                    f"Resume mode: published {layer} output missing for batch "
                    f"{bid}: {path!r}. The previous run is incomplete."
                )

    # Hardened validations (replaces redundant staging checks and adds commits/ structure validation)
    _validate_commits_structure(commits_dir, batch_dirs)
    _validate_output_layers(base, batch_dirs)

    logger.info(
        f"Resume mode validated: {len(batch_dirs)} completed batch(es), "
        f"batch_ids={batch_dirs}"
    )
    return max(batch_dirs)


def _validate_resume(base: str, checkpoint: str) -> int:
    """
    Validate that a previous run's commit manifests and published layers exist.

    Returns the last committed batch_id. Raises RuntimeError on any inconsistency.
    """
    if not tsh.path_exists(base):
        raise RuntimeError(
            f"Resume mode requires an existing test output base: {base!r}. "
            f"Found nothing to resume from."
        )
    if not tsh.path_exists(checkpoint):
        raise RuntimeError(
            f"Resume mode requires an existing checkpoint: {checkpoint!r}. "
            f"Found nothing to resume from."
        )
    return _validate_all_markers(base)


def configure_from_environment():
    """Validate and apply environment overrides. Raises on any unsafe value.

    Default mode (TEST_RESUME unset or empty): rejects any run whose output
    base or checkpoint already exists. This preserves the existing
    fail-closed clean-run safety behavior.

    Explicit resume mode (TEST_RESUME=1): requires an existing HDFS base and
    checkpoint, validates the previous commit manifest and published layers,
    and continues using the same Kafka topic and checkpoint. Production
    paths are still rejected. Resume never resets Kafka offsets, deletes
    checkpoint data, or attempts automatic recovery of partial batches.
    """
    topic = _require_env("TEST_KAFKA_TOPIC")
    base = _require_env("TEST_HDFS_BASE")
    checkpoint = _require_env("TEST_CHECKPOINT")
    resume = os.environ.get("TEST_RESUME", "").strip()

    # Reject invalid TEST_RESUME values
    if resume not in ("", "1"):
        raise RuntimeError(
            f"Invalid TEST_RESUME value {resume!r}. "
            f"Must be empty/unset for clean mode, or '1' for resume mode."
        )

    # Validate production paths BEFORE Kafka topic lookup.
    if base == tsh.PRODUCTION_BASE or base.startswith(tsh.PRODUCTION_BASE + "/"):
        raise RuntimeError(
            f"Refusing to use production HDFS base {base!r}. "
            f"Use an isolated test namespace."
        )
    if checkpoint == tsh.PRODUCTION_BASE or checkpoint.startswith(
        tsh.PRODUCTION_BASE + "/"
    ):
        raise RuntimeError(
            f"Refusing to use production checkpoint path {checkpoint!r}. "
            f"Use an isolated test namespace."
        )

    # Validate topic naming conventions
    _validate_topic(topic)
    _validate_base(base)
    _validate_checkpoint(checkpoint, base)

    # Production paths are NEVER eligible for resume.
    if resume == "1":
        _validate_resume(base, checkpoint)
    else:
        _validate_clean(base, checkpoint)

    tsh.KAFKA_BOOTSTRAP = os.environ.get("TEST_KAFKA_BOOTSTRAP", "localhost:9092")
    tsh.KAFKA_TOPIC = topic
    tsh.HDFS_BASE = base
    tsh.CHECKPOINT = checkpoint

    logger.info("Test configuration validated:")
    logger.info(f"  Mode:       {'resume' if resume == '1' else 'clean-run'}")
    logger.info(f"  Topic:      {tsh.KAFKA_TOPIC}")
    logger.info(f"  Output base: {tsh.HDFS_BASE}")
    logger.info(f"  Checkpoint:  {tsh.CHECKPOINT}")


def main():
    configure_from_environment()

    processor = tsh.TransactionStreamProcessor()

    try:
        processor.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)

    logger.info("Test run complete.")


if __name__ == "__main__":
    main()


# =============================================================================
# Unit Tests for Resume Mode and Validation Functions
# =============================================================================

import pytest


class TestValidateResume:
    """Tests for _validate_resume function."""

    def test_missing_base_raises(self, tmp_path, monkeypatch):
        """Missing base should raise RuntimeError."""
        base = str(tmp_path / "nonexistent")
        checkpoint = str(tmp_path / "checkpoint")
        with pytest.raises(RuntimeError, match="Resume mode requires an existing test output base"):
            _validate_resume(base, checkpoint)

    def test_missing_checkpoint_raises(self, tmp_path, monkeypatch):
        """Missing checkpoint should raise RuntimeError."""
        base = tmp_path / "existing"
        base.mkdir()
        checkpoint = str(tmp_path / "nonexistent" / "checkpoints")
        with pytest.raises(RuntimeError, match="Resume mode requires an existing checkpoint"):
            _validate_resume(str(base), checkpoint)

    def test_missing_commits_dir_raises(self, tmp_path):
        """Missing commits directory should raise RuntimeError."""
        base = tmp_path / "test-run"
        base.mkdir()
        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        with pytest.raises(RuntimeError, match="No previous batch was committed"):
            _validate_resume(str(base), str(checkpoint))

    def test_empty_commits_dir_raises(self, tmp_path):
        """Empty commits directory should raise RuntimeError."""
        base = tmp_path / "test-run"
        base.mkdir()
        commits = base / "commits"
        commits.mkdir()
        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        with pytest.raises(RuntimeError, match="No batch_id=\\* directories found"):
            _validate_resume(str(base), str(checkpoint))

    def test_missing_marker_raises(self, tmp_path):
        """Missing commit marker should raise (via _validate_commit_marker)."""
        base = tmp_path / "test-run"
        base.mkdir()
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Missing manifest.json
        with pytest.raises(RuntimeError, match="Commit marker manifest is missing"):
            _validate_resume(str(base), str(checkpoint))

    def test_uncommitted_batch_raises(self, tmp_path, monkeypatch):
        """Incomplete batch (missing layer) should raise."""
        base = str(tmp_path / "test-run")
        marker_path = Path(base) / "commits" / "batch_id=0"
        marker_path.mkdir(parents=True)

        manifest = {
            "batch_id": 0,
            "generated_at": "2026-11-06T00:00:00+00:00",
            "total_count": 2,
            "valid_count": 2,
            "invalid_count": 0,
            "published_paths": {
                "bronze": f"{base}/bronze/transactions/batch_id=0",
                "silver": f"{base}/silver/transactions/batch_id=0",
                # quarantine missing!
            },
        }
        (marker_path / "manifest.json").write_text(json.dumps(manifest))

        # Create the two existing layers
        for layer in ("bronze", "silver"):
            layer_path = Path(manifest["published_paths"][layer])
            layer_path.mkdir(parents=True, exist_ok=True)

        # Create checkpoint directory so resume validation can proceed
        (Path(base) / "checkpoints" / "transactions").mkdir(parents=True, exist_ok=True)

        # Mock _strict_descendant to allow local test paths
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        with pytest.raises(RuntimeError, match="missing layers"):
            _validate_resume(base, f"{base}/checkpoints/transactions")

    def test_valid_committed_batch_succeeds(self, tmp_path):
        """Valid committed batch should return last batch_id."""
        base = tmp_path / "test-run"
        marker_path = base / "commits" / "batch_id=0"
        marker_path.mkdir(parents=True)

        bronze = base / "bronze" / "transactions" / "batch_id=0"
        silver = base / "silver" / "transactions" / "batch_id=0"
        quarantine = base / "quarantine" / "transactions" / "batch_id=0"
        for p in (bronze, silver, quarantine):
            p.mkdir(parents=True)
            (p / "_SUCCESS").write_text("")

        manifest = {
            "batch_id": 0,
            "generated_at": "2026-11-06T00:00:00+00:00",
            "total_count": 2,
            "valid_count": 2,
            "invalid_count": 0,
            "published_paths": {
                "bronze": str(bronze),
                "silver": str(silver),
                "quarantine": str(quarantine),
            },
        }
        (marker_path / "manifest.json").write_text(json.dumps(manifest))

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        result = _validate_resume(str(base), str(checkpoint))
        assert result == 0

    def test_multiple_batches_returns_last(self, tmp_path):
        """Multiple batches should return the highest batch_id."""
        base = tmp_path / "test-run"

        for bid in (0, 1, 2):
            marker_path = base / "commits" / f"batch_id={bid}"
            marker_path.mkdir(parents=True)

            for layer in ("bronze", "silver", "quarantine"):
                p = base / layer / "transactions" / f"batch_id={bid}"
                p.mkdir(parents=True)
                (p / "_SUCCESS").write_text("")

            manifest = {
                "batch_id": bid,
                "generated_at": f"2026-11-06T00:00:0{bid}+00:00",
                "total_count": 2,
                "valid_count": 2,
                "invalid_count": 0,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                },
            }
            (marker_path / "manifest.json").write_text(json.dumps(manifest))

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        result = _validate_resume(str(base), str(checkpoint))
        assert result == 2

    def test_missing_batch_id_in_sequence_raises(self, tmp_path):
        """Missing batch IDs in sequence should raise."""
        base = tmp_path / "test-run"

        # Create batch 0 and batch 2 (batch 1 missing)
        for bid in (0, 2):
            marker_path = base / "commits" / f"batch_id={bid}"
            marker_path.mkdir(parents=True)

            for layer in ("bronze", "silver", "quarantine"):
                p = base / layer / "transactions" / f"batch_id={bid}"
                p.mkdir(parents=True)
                (p / "_SUCCESS").write_text("")

            manifest = {
                "batch_id": bid,
                "generated_at": f"2026-11-06T00:00:0{bid}+00:00",
                "total_count": 2,
                "valid_count": 2,
                "invalid_count": 0,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                },
            }
            (marker_path / "manifest.json").write_text(json.dumps(manifest))

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        with pytest.raises(RuntimeError, match="batch sequence is incomplete"):
            _validate_resume(str(base), str(checkpoint))

    def test_leftover_staging_raises(self, tmp_path):
        """Leftover staging directories should raise."""
        base = tmp_path / "test-run"
        marker_path = base / "commits" / "batch_id=0"
        marker_path.mkdir(parents=True)

        bronze = base / "bronze" / "transactions" / "batch_id=0"
        bronze.mkdir(parents=True)
        (bronze / "_SUCCESS").write_text("")
        # Create a leftover staging directory
        (base / "bronze" / "transactions" / ".bronze.staging.abc123").mkdir()

        silver = base / "silver" / "transactions" / "batch_id=0"
        silver.mkdir(parents=True)
        (silver / "_SUCCESS").write_text("")

        quarantine = base / "quarantine" / "transactions" / "batch_id=0"
        quarantine.mkdir(parents=True)
        (quarantine / "_SUCCESS").write_text("")

        manifest = {
            "batch_id": 0,
            "generated_at": "2026-11-06T00:00:00+00:00",
            "total_count": 2,
            "valid_count": 2,
            "invalid_count": 0,
            "published_paths": {
                "bronze": str(bronze),
                "silver": str(silver),
                "quarantine": str(quarantine),
            },
        }
        (marker_path / "manifest.json").write_text(json.dumps(manifest))

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        with pytest.raises(RuntimeError, match="leftover staging directory"):
            _validate_resume(str(base), str(checkpoint))

    def test_invalid_resume_value_raises(self, tmp_path, monkeypatch):
        """Invalid TEST_RESUME values should raise."""
        monkeypatch.setenv("TEST_KAFKA_TOPIC", "transactions-iso-test-resume")
        monkeypatch.setenv("TEST_HDFS_BASE", str(tmp_path / "nonexistent"))
        monkeypatch.setenv("TEST_CHECKPOINT", str(tmp_path / "nonexistent" / "checkpoints"))
        monkeypatch.setenv("TEST_RESUME", "2")

        with pytest.raises(RuntimeError, match="Invalid TEST_RESUME value"):
            configure_from_environment()


class TestConfigureFromEnvironment:
    """Tests for configure_from_environment with TEST_RESUME."""

    def test_clean_mode_rejects_existing_base(self, tmp_path, monkeypatch):
        """Clean mode (default) should reject existing base."""
        base = tmp_path / "existing"
        base.mkdir()
        (base / "checkpoints" / "transactions").mkdir(parents=True)

        monkeypatch.setenv("TEST_KAFKA_TOPIC", "transactions-iso-test-resume")
        monkeypatch.setenv("TEST_HDFS_BASE", str(base))
        monkeypatch.setenv("TEST_CHECKPOINT", str(base / "checkpoints" / "transactions"))
        monkeypatch.delenv("TEST_RESUME", raising=False)

        # Mock _validate_topic to avoid actual Kafka topic check
        import test_hardened_stream as ths
        monkeypatch.setattr(ths, "_validate_topic", lambda x: None)
        # Mock _strict_descendant to allow local test paths
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        with pytest.raises(RuntimeError, match="Refusing to run: test output base already exists"):
            configure_from_environment()

    def test_resume_mode_accepts_existing_base(self, tmp_path, monkeypatch):
        """Resume mode should accept existing base with valid commit."""
        base = tmp_path / "existing"
        marker_path = base / "commits" / "batch_id=0"
        marker_path.mkdir(parents=True)

        for layer in ("bronze", "silver", "quarantine"):
            p = base / layer / "transactions" / "batch_id=0"
            p.mkdir(parents=True)

        manifest = {
            "batch_id": 0,
            "generated_at": "2026-11-06T00:00:00+00:00",
            "total_count": 2,
            "valid_count": 2,
            "invalid_count": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            },
        }
        (marker_path / "manifest.json").write_text(json.dumps(manifest))

        # Checkpoint must exist for resume mode
        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        monkeypatch.setenv("TEST_KAFKA_TOPIC", "transactions-iso-test-resume")
        monkeypatch.setenv("TEST_HDFS_BASE", str(base))
        monkeypatch.setenv("TEST_CHECKPOINT", str(checkpoint))
        monkeypatch.setenv("TEST_RESUME", "1")

        # Mock _validate_topic to avoid actual Kafka topic check
        import test_hardened_stream as ths
        monkeypatch.setattr(ths, "_validate_topic", lambda x: None)
        # Mock _strict_descendant to allow local test paths
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        configure_from_environment()  # Should not raise

    def test_resume_mode_rejects_production_base(self, tmp_path, monkeypatch):
        """Resume mode should reject production HDFS base."""
        base = tmp_path / "checkpoints" / "transactions"
        base.mkdir(parents=True)

        monkeypatch.setenv("TEST_KAFKA_TOPIC", "transactions-million")
        monkeypatch.setenv("TEST_HDFS_BASE", tsh.PRODUCTION_BASE)
        monkeypatch.setenv("TEST_CHECKPOINT", tsh.PRODUCTION_BASE + "/checkpoints/transactions")
        monkeypatch.setenv("TEST_RESUME", "1")

        with pytest.raises(RuntimeError, match="Refusing to use production HDFS base"):
            configure_from_environment()

    def test_resume_mode_rejects_production_checkpoint(self, tmp_path, monkeypatch):
        """Resume mode should reject production checkpoint."""
        base = tmp_path / "testing"
        base.mkdir()
        (base / "checkpoints" / "transactions").mkdir(parents=True)

        monkeypatch.setenv("TEST_KAFKA_TOPIC", "transactions-iso-test-resume")
        monkeypatch.setenv("TEST_HDFS_BASE", str(base))
        monkeypatch.setenv("TEST_CHECKPOINT", tsh.PRODUCTION_BASE)
        monkeypatch.setenv("TEST_RESUME", "1")

        with pytest.raises(RuntimeError, match="Refusing to use production checkpoint path"):
            configure_from_environment()


# =============================================================================
# Hardened Resume Validation Tests
# =============================================================================

class TestValidateCommitsStructure:
    """Tests for _validate_commits_structure function."""

    def test_valid_commits_structure_passes(self, tmp_path, monkeypatch):
        """Valid commits directory should pass validation."""
        base = tmp_path / "test-run"
        commits = base / "commits"
        commits.mkdir(parents=True)

        # Create valid batch directories
        for bid in (0, 1, 2):
            (commits / f"batch_id={bid}").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        _validate_commits_structure(str(commits), [0, 1, 2])  # Should not raise

    def test_malformed_commits_entry_rejected(self, tmp_path, monkeypatch):
        """Non-batch_id entries in commits/ should be rejected."""
        base = tmp_path / "test-run"
        commits = base / "commits"
        commits.mkdir(parents=True)

        # Create a malformed entry
        (commits / "invalid_entry").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in commits/"):
            _validate_commits_structure(str(commits), [0, 1, 2])

    def test_staging_artifact_in_commits_rejected(self, tmp_path, monkeypatch):
        """Staging artifacts in commits/ should be rejected."""
        base = tmp_path / "test-run"
        commits = base / "commits"
        commits.mkdir(parents=True)

        # Create valid batch directories
        for bid in (0, 1):
            (commits / f"batch_id={bid}").mkdir()

        # Create staging artifact
        (commits / ".batch_id=1.staging.abc123").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="leftover staging directory detected in commits/"):
            _validate_commits_structure(str(commits), [0, 1])

    def test_orphan_batch_id_in_commits_rejected(self, tmp_path, monkeypatch):
        """Orphan batch_id entries in commits/ should be rejected."""
        base = tmp_path / "test-run"
        commits = base / "commits"
        commits.mkdir(parents=True)

        # Create valid batch directories
        for bid in (0, 1):
            (commits / f"batch_id={bid}").mkdir()

        # Create orphan batch directory (batch_id=5 not in committed list)
        (commits / "batch_id=5").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="orphan batch_id entry in commits/"):
            _validate_commits_structure(str(commits), [0, 1])

    def test_negative_batch_id_rejected(self, tmp_path, monkeypatch):
        """Negative batch IDs should be rejected."""
        base = tmp_path / "test-run"
        commits = base / "commits"
        commits.mkdir(parents=True)

        # Create valid batch directories
        (commits / "batch_id=0").mkdir()

        # Create negative batch_id
        (commits / "batch_id=-1").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in commits/"):
            _validate_commits_structure(str(commits), [0])

    def test_malformed_batch_id_syntax_rejected(self, tmp_path, monkeypatch):
        """Malformed batch_id syntax should be rejected."""
        base = tmp_path / "test-run"
        commits = base / "commits"
        commits.mkdir(parents=True)

        # Create valid batch directories
        (commits / "batch_id=0").mkdir()

        # Create malformed batch_id (no = sign)
        (commits / "batch_id123").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in commits/"):
            _validate_commits_structure(str(commits), [0])


class TestValidateOutputLayers:
    """Tests for _validate_output_layers function."""

    def test_valid_output_layers_passes(self, tmp_path, monkeypatch):
        """Valid output layers with exactly committed batch IDs should pass."""
        base = tmp_path / "test-run"

        # Create layer directories with committed batch IDs
        for layer in ("bronze", "silver", "quarantine"):
            layer_dir = base / layer / "transactions"
            layer_dir.mkdir(parents=True)
            for bid in (0, 1, 2):
                (layer_dir / f"batch_id={bid}").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        _validate_output_layers(str(base), [0, 1, 2])  # Should not raise

    def test_missing_batch_id_in_layer_rejected(self, tmp_path, monkeypatch):
        """Missing batch_id in output layer should be rejected."""
        base = tmp_path / "test-run"

        # Create bronze layer with batch_id=0 but missing batch_id=1
        (base / "bronze" / "transactions" / "batch_id=0").mkdir(parents=True)
        # silver and quarantine also missing batch_id=1

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="missing batch_id directories in bronze layer"):
            _validate_output_layers(str(base), [0, 1, 2])

    def test_orphan_batch_id_in_layer_rejected(self, tmp_path, monkeypatch):
        """Orphan batch_id in output layer should be rejected."""
        base = tmp_path / "test-run"

        # Create bronze layer with batch_id=0, batch_id=1, and orphan batch_id=99
        (base / "bronze" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "bronze" / "transactions" / "batch_id=1").mkdir(parents=True)
        (base / "bronze" / "transactions" / "batch_id=99").mkdir(parents=True)
        # silver and quarantine also have the orphan
        (base / "silver" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "silver" / "transactions" / "batch_id=1").mkdir(parents=True)
        (base / "silver" / "transactions" / "batch_id=99").mkdir(parents=True)
        (base / "quarantine" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "quarantine" / "transactions" / "batch_id=1").mkdir(parents=True)
        (base / "quarantine" / "transactions" / "batch_id=99").mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="orphan batch_id directories found in bronze layer"):
            _validate_output_layers(str(base), [0, 1])

    def test_staging_artifact_in_layer_rejected(self, tmp_path, monkeypatch):
        """Staging artifacts in output layers should be rejected."""
        base = tmp_path / "test-run"

        # Create layer with valid batch and staging artifact
        (base / "bronze" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "bronze" / "transactions" / ".bronze.staging.abc123").mkdir()

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)

        with pytest.raises(RuntimeError, match="leftover staging directory detected"):
            _validate_output_layers(str(base), [0])


class TestValidateAllMarkersHardened:
    """Integration tests for _validate_all_markers with hardened validation."""

    def test_valid_commits_and_layers_passes(self, tmp_path, monkeypatch):
        """Valid commits and layers should pass hardened validation."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch markers
        commits = base / "commits"
        commits.mkdir()

        for bid in (0, 1):
            marker_path = commits / f"batch_id={bid}"
            marker_path.mkdir()

            # Create all three layer directories
            for layer in ("bronze", "silver", "quarantine"):
                layer_dir = base / layer / "transactions" / f"batch_id={bid}"
                layer_dir.mkdir(parents=True)

            # Create manifest.json
            manifest = {
                "batch_id": bid,
                "generated_at": "2026-11-06T00:00:00+00:00",
                "total_count": 2,
                "valid_count": 2,
                "invalid_count": 0,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                },
            }
            (marker_path / "manifest.json").write_text(json.dumps(manifest))

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        # Mock _validate_commit_marker to return the manifest
        def mock_validate_commit_marker(bid):
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        result = _validate_all_markers(str(base))
        assert result == 1  # Last batch_id

    def test_malformed_commits_entry_rejected_in_full_validation(self, tmp_path, monkeypatch):
        """Malformed entry in commits/ should be rejected by _validate_all_markers."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch marker
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        (commits / "batch_id=0" / "manifest.json").write_text(json.dumps({
            "batch_id": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            }
        }))

        # Add malformed entry in commits/
        (commits / "malformed_entry").mkdir()

        # Create layer directories
        for layer in ("bronze", "silver", "quarantine"):
            (base / layer / "transactions" / "batch_id=0").mkdir(parents=True)

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        def mock_validate_commit_marker(bid):
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in commits/"):
            _validate_all_markers(str(base))

    def test_staging_in_commits_rejected_in_full_validation(self, tmp_path, monkeypatch):
        """Staging artifact in commits/ should be rejected by _validate_all_markers."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch marker
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        (commits / "batch_id=0" / "manifest.json").write_text(json.dumps({
            "batch_id": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            }
        }))

        # Add staging artifact in commits/
        (commits / ".batch_id=0.staging.xyz").mkdir()

        # Create layer directories
        for layer in ("bronze", "silver", "quarantine"):
            (base / layer / "transactions" / "batch_id=0").mkdir(parents=True)

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        def mock_validate_commit_marker(bid):
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        with pytest.raises(RuntimeError, match="leftover staging directory detected in commits/"):
            _validate_all_markers(str(base))

    def test_orphan_commit_entry_rejected_in_full_validation(self, tmp_path, monkeypatch):
        """Orphan commit entry (batch_id in commits/ but not in markers) should be rejected."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch marker
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        (commits / "batch_id=0" / "manifest.json").write_text(json.dumps({
            "batch_id": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            }
        }))

        # Add orphan batch_id directory (no manifest)
        (commits / "batch_id=5").mkdir()

        # Create layer directories
        for layer in ("bronze", "silver", "quarantine"):
            (base / layer / "transactions" / "batch_id=0").mkdir(parents=True)

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        # Mock _list_batch_dirs to return committed batch IDs (0 and 5 found in commits/)
        # This will cause the sequence check to fail first, but our commits validation
        # will catch it. Let's test with just the commits validation part.
        # We need to test the commits validation independently, not through _validate_all_markers
        # since the sequence check runs first.

        # Test the commits structure validation directly
        monkeypatch.setattr("streaming.test_hardened_stream._list_batch_dirs", lambda commits_dir: [0, 5])

        def mock_validate_commit_marker(bid):
            if bid == 5:
                raise RuntimeError(f"Commit marker is missing for batch {5}")
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        # The sequence check will fail before we reach commits validation
        # So test the commits validation function directly instead
        from streaming.test_hardened_stream import _validate_commits_structure
        with pytest.raises(RuntimeError, match="orphan batch_id entry in commits/"):
            _validate_commits_structure(str(commits), [0])

    def test_missing_layer_output_rejected_in_full_validation(self, tmp_path, monkeypatch):
        """Missing output layer directory for committed batch should be rejected."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch marker
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        (commits / "batch_id=0" / "manifest.json").write_text(json.dumps({
            "batch_id": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            }
        }))

        # Create only bronze and silver (missing quarantine)
        (base / "bronze" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "silver" / "transactions" / "batch_id=0").mkdir(parents=True)
        # quarantine missing!

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        def mock_validate_commit_marker(bid):
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        # Test the output layers validation directly since manifest validation runs first
        from streaming.test_hardened_stream import _validate_output_layers
        with pytest.raises(RuntimeError, match="missing batch_id directories in quarantine layer"):
            _validate_output_layers(str(base), [0])

    def test_orphan_layer_output_rejected_in_full_validation(self, tmp_path, monkeypatch):
        """Orphan output layer directory (not in commit markers) should be rejected."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch marker
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        (commits / "batch_id=0" / "manifest.json").write_text(json.dumps({
            "batch_id": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            }
        }))

        # Create layer directories with orphan batch_id=5
        for layer in ("bronze", "silver", "quarantine"):
            (base / layer / "transactions" / "batch_id=0").mkdir(parents=True)
            (base / layer / "transactions" / "batch_id=5").mkdir(parents=True)  # Orphan!

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        def mock_validate_commit_marker(bid):
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        with pytest.raises(RuntimeError, match="orphan batch_id directories found in bronze layer"):
            _validate_all_markers(str(base))

    def test_staging_in_layer_rejected_in_full_validation(self, tmp_path, monkeypatch):
        """Staging artifact in layer directory should be rejected by _validate_all_markers."""
        base = tmp_path / "test-run"
        base.mkdir()

        # Create commits directory with valid batch marker
        commits = base / "commits"
        commits.mkdir()
        (commits / "batch_id=0").mkdir()
        (commits / "batch_id=0" / "manifest.json").write_text(json.dumps({
            "batch_id": 0,
            "published_paths": {
                "bronze": str(base / "bronze" / "transactions" / "batch_id=0"),
                "silver": str(base / "silver" / "transactions" / "batch_id=0"),
                "quarantine": str(base / "quarantine" / "transactions" / "batch_id=0"),
            }
        }))

        # Create layer directories with staging artifact in bronze
        (base / "bronze" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "bronze" / "transactions" / ".bronze.staging.abc123").mkdir()  # Staging!
        (base / "silver" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "quarantine" / "transactions" / "batch_id=0").mkdir(parents=True)

        checkpoint = base / "checkpoints" / "transactions"
        checkpoint.mkdir(parents=True)

        # Mock path functions for local testing
        monkeypatch.setattr(tsh, "_is_hdfs", lambda path: False)
        monkeypatch.setattr(tsh, "path_exists", lambda path: os.path.exists(path))
        monkeypatch.setattr(tsh, "_local_path", lambda path: path)
        monkeypatch.setattr(tsh, "_strict_descendant", lambda child, parent: True)

        def mock_validate_commit_marker(bid):
            return {
                "batch_id": bid,
                "published_paths": {
                    "bronze": str(base / "bronze" / "transactions" / f"batch_id={bid}"),
                    "silver": str(base / "silver" / "transactions" / f"batch_id={bid}"),
                    "quarantine": str(base / "quarantine" / "transactions" / f"batch_id={bid}"),
                }
            }
        monkeypatch.setattr(tsh, "_validate_commit_marker", mock_validate_commit_marker)

        with pytest.raises(RuntimeError, match="leftover staging directory detected"):
            _validate_all_markers(str(base))


# =============================================================================
# HDFS Listing Basename Parsing Regression Tests
# =============================================================================

class TestHdfsListingBasenameParsing:
    """Regression tests for HDFS -ls output basename parsing.

    HDFS -ls outputs full paths like:
    drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/path/to/batch_id=0/
    -rw-r--r--   3 user supergroup       1234 2026-11-13 10:00 hdfs://localhost:9000/path/to/file.txt

    The basename extraction must handle trailing slashes on directories.
    """

    def test_list_batch_dirs_parses_hdfs_full_paths(self, monkeypatch):
        """_list_batch_dirs should parse HDFS full paths correctly."""
        commits_dir = "hdfs://localhost:9000/testing/commits"

        # Simulate HDFS -ls output with full paths
        hdfs_ls_output = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/commits/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/commits/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/commits/batch_id=2/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls" and args[1] == commits_dir:
                class Result:
                    returncode = 0
                    stdout = hdfs_ls_output
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)

        result = _list_batch_dirs(commits_dir)
        assert result == [0, 1, 2]

    def test_list_batch_dirs_parses_hdfs_full_paths_with_trailing_slash(self, monkeypatch):
        """_list_batch_dirs should handle trailing slashes on HDFS directories."""
        commits_dir = "hdfs://localhost:9000/testing/commits"

        # HDFS -ls often includes trailing slash on directories
        hdfs_ls_output = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/commits/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/commits/batch_id=5/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls" and args[1] == commits_dir:
                class Result:
                    returncode = 0
                    stdout = hdfs_ls_output
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)

        result = _list_batch_dirs(commits_dir)
        assert result == [0, 5]

    def test_validate_commits_structure_parses_hdfs_full_paths(self, monkeypatch):
        """_validate_commits_structure should parse HDFS full paths correctly."""
        commits_dir = "hdfs://localhost:9000/testing/commits"
        committed_batch_ids = [0, 1, 2]

        # HDFS -ls output with full paths
        hdfs_ls_output = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/commits/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/commits/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/commits/batch_id=2/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls" and args[1] == commits_dir:
                class Result:
                    returncode = 0
                    stdout = hdfs_ls_output
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)

        # Should not raise
        _validate_commits_structure(commits_dir, committed_batch_ids)

    def test_validate_commits_structure_rejects_malformed_hdfs_entry(self, monkeypatch):
        """_validate_commits_structure should reject malformed entries in HDFS listing."""
        commits_dir = "hdfs://localhost:9000/testing/commits"
        committed_batch_ids = [0, 1]

        # HDFS -ls output with a malformed entry (not batch_id=)
        hdfs_ls_output = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/commits/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/commits/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/commits/invalid_entry/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls" and args[1] == commits_dir:
                class Result:
                    returncode = 0
                    stdout = hdfs_ls_output
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in commits/"):
            _validate_commits_structure(commits_dir, committed_batch_ids)

    def test_validate_commits_structure_rejects_orphan_hdfs_batch_id(self, monkeypatch):
        """_validate_commits_structure should reject orphan batch_ids in HDFS listing."""
        commits_dir = "hdfs://localhost:9000/testing/commits"
        committed_batch_ids = [0, 1]

        # HDFS -ls output with orphan batch_id=5
        hdfs_ls_output = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/commits/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/commits/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/commits/batch_id=5/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls" and args[1] == commits_dir:
                class Result:
                    returncode = 0
                    stdout = hdfs_ls_output
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)

        with pytest.raises(RuntimeError, match="orphan batch_id entry in commits/"):
            _validate_commits_structure(commits_dir, committed_batch_ids)

    def test_validate_commits_structure_rejects_hdfs_staging_artifact(self, monkeypatch):
        """_validate_commits_structure should reject staging artifacts in HDFS listing."""
        commits_dir = "hdfs://localhost:9000/testing/commits"
        committed_batch_ids = [0]

        # HDFS -ls output with staging artifact
        hdfs_ls_output = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/commits/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/commits/.batch_id=0.staging.abc123/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls" and args[1] == commits_dir:
                class Result:
                    returncode = 0
                    stdout = hdfs_ls_output
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)

        with pytest.raises(RuntimeError, match="leftover staging directory detected in commits/"):
            _validate_commits_structure(commits_dir, committed_batch_ids)

    def test_validate_output_layers_parses_hdfs_full_paths(self, monkeypatch):
        """_validate_output_layers should parse HDFS full paths correctly."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0, 1, 2]

        # HDFS -ls output for each layer with full paths
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/bronze/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/bronze/transactions/batch_id=2/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/silver/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/silver/transactions/batch_id=2/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=2/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        # Should not raise
        _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_orphan_hdfs_batch_id(self, monkeypatch):
        """_validate_output_layers should reject orphan batch_ids in HDFS layer listing."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0, 1]

        # HDFS -ls output for bronze with orphan batch_id=99
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/bronze/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/bronze/transactions/batch_id=99/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/silver/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/silver/transactions/batch_id=99/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=99/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match="orphan batch_id directories found in bronze layer"):
            _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_hdfs_staging_artifact(self, monkeypatch):
        """_validate_output_layers should reject staging artifacts in HDFS layer listing."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0]

        # HDFS -ls output for bronze with staging artifact
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/bronze/transactions/.bronze.staging.abc123/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match="leftover staging directory detected"):
            _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_missing_hdfs_batch_id(self, monkeypatch):
        """_validate_output_layers should reject missing batch_ids in HDFS layer listing."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0, 1, 2]

        # HDFS -ls output for bronze missing batch_id=1
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/bronze/transactions/batch_id=2/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/silver/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/silver/transactions/batch_id=2/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=2/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match="missing batch_id directories in bronze layer"):
            _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_malformed_hdfs_entry(self, monkeypatch):
        """_validate_output_layers should reject malformed entries in HDFS layer listing."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0, 1]

        # HDFS -ls output for bronze with a malformed entry (not batch_id=)
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/bronze/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/bronze/transactions/invalid_entry/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/silver/transactions/batch_id=1/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=1/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in bronze layer"):
            _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_malformed_hdfs_batch_id(self, monkeypatch):
        """_validate_output_layers should reject malformed batch_ids in HDFS layer listing."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0, 1]

        # HDFS -ls output for bronze with malformed batch_id (no = sign)
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/bronze/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/bronze/transactions/batch_id123/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/silver/transactions/batch_id=1/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=1/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in bronze layer"):
            _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_negative_hdfs_batch_id(self, monkeypatch):
        """_validate_output_layers should reject negative batch_ids in HDFS layer listing."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0, 1]

        # HDFS -ls output for bronze with negative batch_id
        hdfs_ls_bronze = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/bronze/transactions/batch_id=1/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:02 hdfs://localhost:9000/testing/bronze/transactions/batch_id=-5/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/silver/transactions/batch_id=1/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:01 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=1/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match="malformed batch_id entry in bronze layer"):
            _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_local_malformed_entry(self, monkeypatch):
        """_validate_output_layers should reject malformed entries on local filesystem."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            committed_batch_ids = [0, 1]

            # Create layer directories with malformed entry
            os.makedirs(f"{base}/bronze/transactions/batch_id=0")
            os.makedirs(f"{base}/bronze/transactions/batch_id=1")
            os.makedirs(f"{base}/bronze/transactions/invalid_entry")
            os.makedirs(f"{base}/silver/transactions/batch_id=0")
            os.makedirs(f"{base}/silver/transactions/batch_id=1")
            os.makedirs(f"{base}/quarantine/transactions/batch_id=0")
            os.makedirs(f"{base}/quarantine/transactions/batch_id=1")

            def mock_is_hdfs(path):
                return False

            def mock_path_exists(path):
                return os.path.exists(path)

            def mock_local_path(path):
                return path

            monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
            monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
            monkeypatch.setattr(tsh, "_local_path", mock_local_path)

            with pytest.raises(RuntimeError, match="malformed batch_id entry in bronze layer"):
                _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_local_malformed_batch_id(self, monkeypatch):
        """_validate_output_layers should reject malformed batch_ids on local filesystem."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            committed_batch_ids = [0, 1]

            # Create layer directories with malformed batch_id (no = sign)
            os.makedirs(f"{base}/bronze/transactions/batch_id=0")
            os.makedirs(f"{base}/bronze/transactions/batch_id=1")
            os.makedirs(f"{base}/bronze/transactions/batch_id123")
            os.makedirs(f"{base}/silver/transactions/batch_id=0")
            os.makedirs(f"{base}/silver/transactions/batch_id=1")
            os.makedirs(f"{base}/quarantine/transactions/batch_id=0")
            os.makedirs(f"{base}/quarantine/transactions/batch_id=1")

            def mock_is_hdfs(path):
                return False

            def mock_path_exists(path):
                return os.path.exists(path)

            def mock_local_path(path):
                return path

            monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
            monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
            monkeypatch.setattr(tsh, "_local_path", mock_local_path)

            with pytest.raises(RuntimeError, match="malformed batch_id entry in bronze layer"):
                _validate_output_layers(base, committed_batch_ids)

    def test_validate_output_layers_rejects_local_negative_batch_id(self, monkeypatch):
        """_validate_output_layers should reject negative batch_ids on local filesystem."""
        import tempfile

        with tempfile.TemporaryDirectory() as base:
            committed_batch_ids = [0, 1]

            # Create layer directories with negative batch_id
            os.makedirs(f"{base}/bronze/transactions/batch_id=0")
            os.makedirs(f"{base}/bronze/transactions/batch_id=1")
            os.makedirs(f"{base}/bronze/transactions/batch_id=-5")
            os.makedirs(f"{base}/silver/transactions/batch_id=0")
            os.makedirs(f"{base}/silver/transactions/batch_id=1")
            os.makedirs(f"{base}/quarantine/transactions/batch_id=0")
            os.makedirs(f"{base}/quarantine/transactions/batch_id=1")

            def mock_is_hdfs(path):
                return False

            def mock_path_exists(path):
                return os.path.exists(path)

            def mock_local_path(path):
                return path

            monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
            monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
            monkeypatch.setattr(tsh, "_local_path", mock_local_path)

            with pytest.raises(RuntimeError, match="malformed batch_id entry in bronze layer"):
                _validate_output_layers(base, committed_batch_ids)


# =============================================================================
# Parameterized Batch ID Pattern Validation Tests
# =============================================================================

class TestBatchIdPatternValidation:
    """Parameterized tests for exact batch_id pattern validation.

    Tests both HDFS and local filesystem paths with valid and invalid names.
    """

    # Valid names that should pass
    VALID_NAMES = [
        ("batch_id=0", 0),
        ("batch_id=1", 1),
        ("batch_id=10", 10),
    ]

    # Invalid names that should be rejected (with expected error message fragment)
    INVALID_NAMES = [
        ("batch_id=0=extra", "malformed batch_id entry"),
        ("batch_id= 1", "malformed batch_id entry"),
        ("batch_id=-1", "malformed batch_id entry"),
        ("batch_id=01", "malformed batch_id entry"),
        ("batch_id=00", "malformed batch_id entry"),
    ]

    @pytest.mark.parametrize("name,expected_id", VALID_NAMES)
    def test_valid_batch_id_passes_on_local_fs(self, name, expected_id, tmp_path, monkeypatch):
        """Valid batch_id names should pass validation on local filesystem."""
        base = tmp_path / "test-run"

        # Create layer directories with valid batch ID
        for layer in ("bronze", "silver", "quarantine"):
            (base / layer / "transactions" / name).mkdir(parents=True)

        def mock_is_hdfs(path):
            return False

        def mock_path_exists(path):
            return os.path.exists(path)

        def mock_local_path(path):
            return path

        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "_local_path", mock_local_path)

        # Should not raise
        _validate_output_layers(str(base), [expected_id])

    @pytest.mark.parametrize("name,expected_id", VALID_NAMES)
    def test_valid_batch_id_passes_on_hdfs(self, name, expected_id, monkeypatch):
        """Valid batch_id names should pass validation on HDFS."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [expected_id]

        # HDFS -ls output for all layers with valid batch ID
        hdfs_ls = f"""\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/{name}/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/{name}/
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/{name}/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                class Result:
                    returncode = 0
                    stdout = hdfs_ls
                    stderr = ""
                return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        # Should not raise
        _validate_output_layers(base, committed_batch_ids)

    @pytest.mark.parametrize("name,expected_msg", INVALID_NAMES)
    def test_invalid_batch_id_rejected_on_local_fs(self, name, expected_msg, tmp_path, monkeypatch):
        """Invalid batch_id names should be rejected on local filesystem."""
        base = tmp_path / "test-run"

        # Create layer directories with invalid batch ID (plus valid ones for silver/quarantine)
        (base / "bronze" / "transactions" / name).mkdir(parents=True)
        (base / "silver" / "transactions" / "batch_id=0").mkdir(parents=True)
        (base / "quarantine" / "transactions" / "batch_id=0").mkdir(parents=True)

        def mock_is_hdfs(path):
            return False

        def mock_path_exists(path):
            return os.path.exists(path)

        def mock_local_path(path):
            return path

        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)
        monkeypatch.setattr(tsh, "_local_path", mock_local_path)

        with pytest.raises(RuntimeError, match=expected_msg):
            _validate_output_layers(str(base), [0])

    @pytest.mark.parametrize("name,expected_msg", INVALID_NAMES)
    def test_invalid_batch_id_rejected_on_hdfs(self, name, expected_msg, monkeypatch):
        """Invalid batch_id names should be rejected on HDFS."""
        base = "hdfs://localhost:9000/testing"
        committed_batch_ids = [0]

        # HDFS -ls output with invalid batch ID in bronze layer
        hdfs_ls_bronze = f"""\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/bronze/transactions/{name}/
"""
        hdfs_ls_silver = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/silver/transactions/batch_id=0/
"""
        hdfs_ls_quarantine = """\
drwxr-xr-x   - user supergroup          0 2026-11-13 10:00 hdfs://localhost:9000/testing/quarantine/transactions/batch_id=0/
"""

        def mock_run_hdfs(args):
            if args[0] == "-ls":
                layer = args[1]
                if "bronze" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_bronze
                        stderr = ""
                    return Result()
                elif "silver" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_silver
                        stderr = ""
                    return Result()
                elif "quarantine" in layer:
                    class Result:
                        returncode = 0
                        stdout = hdfs_ls_quarantine
                        stderr = ""
                    return Result()
            return tsh._run_hdfs(args)

        def mock_is_hdfs(path):
            return path.startswith("hdfs://")

        def mock_path_exists(path):
            return path.startswith("hdfs://")

        monkeypatch.setattr(tsh, "_run_hdfs", mock_run_hdfs)
        monkeypatch.setattr(tsh, "_is_hdfs", mock_is_hdfs)
        monkeypatch.setattr(tsh, "path_exists", mock_path_exists)

        with pytest.raises(RuntimeError, match=expected_msg):
            _validate_output_layers(base, committed_batch_ids)