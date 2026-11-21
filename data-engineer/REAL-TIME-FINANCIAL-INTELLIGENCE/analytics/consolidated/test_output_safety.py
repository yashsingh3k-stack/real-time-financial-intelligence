import os
import subprocess
import sys
from pathlib import Path as FilePath
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(FilePath(__file__).resolve().parent))

import pytest

from output_safety import (
    make_staging_path,
    path_exists,
    prepare_output_paths,
)


def test_existing_local_final_path_is_rejected(tmp_path):
    final = tmp_path / "existing"
    final.mkdir()

    with pytest.raises(FileExistsError, match="final output already exists"):
        prepare_output_paths(str(final))


def test_new_local_path_returns_sibling_staging_path(tmp_path):
    final = tmp_path / "analytics_output"

    staging = prepare_output_paths(str(final), run_id="test123")

    assert staging == str(tmp_path / ".analytics_output.staging.test123")
    assert not os.path.exists(staging)
    assert not final.exists()


def test_existing_local_staging_path_is_rejected(tmp_path):
    final = tmp_path / "analytics_output"
    staging = tmp_path / ".analytics_output.staging.test123"
    staging.mkdir()

    with pytest.raises(FileExistsError, match="staging path already exists"):
        prepare_output_paths(str(final), run_id="test123")


def test_hdfs_existing_path_detection():
    with patch("output_safety.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess([], 0, "", "")
        assert path_exists("hdfs://localhost:9000/test/output") is True


def test_hdfs_missing_path_detection():
    with patch("output_safety.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess([], 1, "", "")
        assert path_exists("hdfs://localhost:9000/test/output") is False


def test_hdfs_check_error_is_not_treated_as_missing():
    with patch("output_safety.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess(
            [], 2, "", "Connection refused"
        )

        with pytest.raises(RuntimeError, match="Connection refused"):
            path_exists("hdfs://localhost:9000/test/output")


def test_hdfs_staging_path_is_a_sibling():
    staging = make_staging_path(
        "hdfs://localhost:9000/financial-intelligence/analytics/output",
        run_id="test123",
    )

    assert staging == (
        "hdfs://localhost:9000/financial-intelligence/analytics/"
        ".output.staging.test123"
    )


def test_file_uri_local_path(tmp_path):
    final = tmp_path / "analytics_output"

    staging = prepare_output_paths(
        f"file://{final}",
        run_id="test123",
    )

    assert staging == str(tmp_path / ".analytics_output.staging.test123")


def test_hdfs_connection_failure_is_not_treated_as_missing():
    with patch("output_safety.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess(
            [], 1, "", "Connection refused"
        )

        with pytest.raises(RuntimeError, match="Connection refused"):
            path_exists("hdfs://localhost:9000/test/output")


def test_local_publish_moves_staging_to_final(tmp_path):
    from output_safety import publish_staging

    staging = tmp_path / ".analytics.staging.test123"
    final = tmp_path / "analytics"

    staging.mkdir()
    (staging / "result.txt").write_text("verified", encoding="utf-8")

    result = publish_staging(str(staging), str(final))

    assert result == str(final)
    assert final.is_dir()
    assert (final / "result.txt").read_text(encoding="utf-8") == "verified"
    assert not staging.exists()


def test_local_publish_rejects_existing_final(tmp_path):
    from output_safety import publish_staging

    staging = tmp_path / ".analytics.staging.test123"
    final = tmp_path / "analytics"

    staging.mkdir()
    final.mkdir()

    with pytest.raises(FileExistsError, match="final output already exists"):
        publish_staging(str(staging), str(final))

    assert staging.is_dir()
    assert final.is_dir()


def test_local_publish_rejects_missing_staging(tmp_path):
    from output_safety import publish_staging

    staging = tmp_path / ".analytics.staging.missing"
    final = tmp_path / "analytics"

    with pytest.raises(FileNotFoundError, match="staging path does not exist"):
        publish_staging(str(staging), str(final))

    assert not final.exists()


def _mock_spark_file_context():
    spark = MagicMock()
    file_context = MagicMock()

    jvm = spark.sparkContext._jvm
    jvm.java.net.URI.return_value = "mock-hdfs-uri"
    jvm.org.apache.hadoop.fs.Path.side_effect = lambda value: value
    jvm.org.apache.hadoop.fs.FileContext.getFileContext.return_value = (
        file_context
    )

    return spark, file_context


def test_hdfs_publish_success():
    from output_safety import publish_staging

    staging = "hdfs://localhost:9000/test/.analytics.staging.test123"
    final = "hdfs://localhost:9000/test/analytics"

    spark, file_context = _mock_spark_file_context()

    with patch(
        "output_safety.path_exists",
        side_effect=[False, True, True, False],
    ):
        assert publish_staging(staging, final, spark=spark) == final

    assert file_context.rename.call_count == 1
    rename_args = file_context.rename.call_args.args
    assert rename_args[:2] == (staging, final)
    assert len(rename_args) == 3


def test_hdfs_publish_rejects_existing_destination_atomically():
    from output_safety import publish_staging

    staging = "hdfs://localhost:9000/test/.analytics.staging.test123"
    final = "hdfs://localhost:9000/test/analytics"

    spark, file_context = _mock_spark_file_context()
    file_context.rename.side_effect = Exception(
        "org.apache.hadoop.fs.FileAlreadyExistsException: destination exists"
    )

    with patch(
        "output_safety.path_exists",
        side_effect=[False, True],
    ):
        with pytest.raises(FileExistsError, match="Refusing to publish"):
            publish_staging(staging, final, spark=spark)

    assert file_context.rename.call_count == 1
    rename_args = file_context.rename.call_args.args
    assert rename_args[:2] == (staging, final)
    assert len(rename_args) == 3


def test_hdfs_publish_failure_preserves_staging():
    from output_safety import publish_staging

    staging = "hdfs://localhost:9000/test/.analytics.staging.test123"
    final = "hdfs://localhost:9000/test/analytics"

    spark, file_context = _mock_spark_file_context()
    file_context.rename.side_effect = Exception("Permission denied")

    with patch(
        "output_safety.path_exists",
        side_effect=[False, True],
    ):
        with pytest.raises(RuntimeError, match="Permission denied"):
            publish_staging(staging, final, spark=spark)

    assert file_context.rename.call_count == 1
    rename_args = file_context.rename.call_args.args
    assert rename_args[:2] == (staging, final)
    assert len(rename_args) == 3


def test_local_publish_rejects_atomic_destination_collision(tmp_path):
    from output_safety import publish_staging

    staging = tmp_path / ".analytics.staging.race"
    final = tmp_path / "analytics"

    staging.mkdir()
    (staging / "result.txt").write_text("staging", encoding="utf-8")

    final.mkdir()
    (final / "result.txt").write_text("original", encoding="utf-8")

    # Simulate destination appearing after the initial existence check.
    with patch(
        "output_safety.path_exists",
        side_effect=[False, True],
    ):
        with pytest.raises(
            FileExistsError,
            match="Refusing to publish over existing output",
        ):
            publish_staging(str(staging), str(final))

    assert (final / "result.txt").read_text(encoding="utf-8") == "original"
    assert (staging / "result.txt").read_text(encoding="utf-8") == "staging"
    assert final.is_dir()
    assert staging.is_dir()
