import json
import os
import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from unittest.mock import MagicMock

import runner


class FakeDataFrame:
    def __init__(self, count=2, fail_write=False):
        self.rows = count
        self.fail_write = fail_write
        self.write = self

    def mode(self, value):
        assert value == "errorifexists"
        return self

    def count(self):
        return self.rows

    def parquet(self, path):
        if self.fail_write:
            raise RuntimeError("Simulated Parquet write failure")
        os.makedirs(path)
        with open(os.path.join(path, "_SUCCESS"), "w") as f:
            f.write("")


class FakeReadFrame:
    def __init__(self, count=2):
        self.rows = count

    def count(self):
        return self.rows


class FakeSpark:
    def __init__(self, actual_count=2):
        self.actual_count = actual_count
        self.read = self

    def parquet(self, path):
        return FakeReadFrame(self.actual_count)


@pytest.fixture
def setup_writer(tmp_path):
    output = str(tmp_path / "analytics_output")

    dataframes = {
        "high_value_df": FakeDataFrame(),
        "high_activity_df": FakeDataFrame(),
        "customer_relative_df": FakeDataFrame(),
        "anomalies_df": FakeDataFrame(),
    }

    results = {
        "high_value_transactions": [],
        "high_activity_customers": [],
        "customer_relative_high_amounts": [],
        "total_flagged": 0,
        **dataframes,
    }

    instance = runner.AnalyticsRunner(
        input_path="/silver/transactions",
        output_base=output,
        spark=FakeSpark(),
    )

    return instance, output, results, dataframes


def test_successful_json_parquet_and_publication(setup_writer, monkeypatch):
    instance, output, results, _ = setup_writer
    published = []

    monkeypatch.setattr(
        runner, "publish_staging",
        lambda staging, final, spark=None: published.append((staging, final))
    )

    instance.write_outputs({"total_transactions": 10}, results)

    assert len(published) == 1
    staging, final = published[0]
    assert final == output

    with open(os.path.join(staging, "analytics_summary.json")) as f:
        summary = json.load(f)

    assert summary["aggregates"]["total_transactions"] == 10
    assert len([
        name for name in os.listdir(os.path.join(staging, "anomalies"))
    ]) == 4


def test_json_serialization_failure(setup_writer):
    instance, _, results, _ = setup_writer

    with pytest.raises(TypeError):
        instance.write_outputs({"invalid": object()}, results)


def test_json_write_failure(setup_writer, monkeypatch):
    instance, _, results, _ = setup_writer

    real_open = open

    def failing_open(path, mode="r", *args, **kwargs):
        if str(path).endswith("analytics_summary.json") and mode == "x":
            raise OSError("Simulated JSON write failure")
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr("builtins.open", failing_open)

    with pytest.raises(OSError, match="JSON write failure"):
        instance.write_outputs({}, results)


def test_json_readback_failure(setup_writer, monkeypatch):
    instance, _, results, _ = setup_writer

    monkeypatch.setattr(
        runner.json, "load",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            ValueError("Invalid JSON")
        ),
    )

    with pytest.raises(ValueError, match="Invalid JSON"):
        instance.write_outputs({}, results)


def test_parquet_write_failure(setup_writer):
    instance, _, results, dataframes = setup_writer
    dataframes["high_value_df"].fail_write = True

    with pytest.raises(RuntimeError, match="Parquet write failure"):
        instance.write_outputs({}, results)


def test_missing_parquet_output(setup_writer, monkeypatch):
    instance, _, results, _ = setup_writer
    original = runner.path_exists

    def missing_dataset(path):
        if path.endswith("/high_value_transactions"):
            return False
        return original(path)

    monkeypatch.setattr(runner, "path_exists", missing_dataset)

    with pytest.raises(RuntimeError, match="Parquet output is missing"):
        instance.write_outputs({}, results)


def test_parquet_row_count_mismatch(setup_writer):
    instance, _, results, _ = setup_writer
    instance.spark = FakeSpark(actual_count=99)

    with pytest.raises(RuntimeError, match="row-count mismatch"):
        instance.write_outputs({}, results)


def test_publication_failure_preserves_staging(setup_writer, monkeypatch):
    instance, _, results, _ = setup_writer
    staging_paths = []

    def failing_publish(staging, final, spark=None):
        staging_paths.append(staging)
        raise RuntimeError("Simulated publication failure")

    monkeypatch.setattr(runner, "publish_staging", failing_publish)

    with pytest.raises(RuntimeError, match="publication failure"):
        instance.write_outputs({}, results)

    assert len(staging_paths) == 1
    assert os.path.isdir(staging_paths[0])
    assert os.path.isfile(
        os.path.join(staging_paths[0], "analytics_summary.json")
    )


def test_existing_final_output_rejected(setup_writer, monkeypatch):
    instance, output, results, _ = setup_writer
    os.mkdir(output)

    with pytest.raises(FileExistsError, match="final output already exists"):
        instance.write_outputs({}, results)


def test_publication_not_called_when_parquet_verification_fails(
    setup_writer, monkeypatch
):
    instance, _, results, _ = setup_writer
    instance.spark = FakeSpark(actual_count=99)

    publish = MagicMock()
    monkeypatch.setattr(runner, "publish_staging", publish)

    with pytest.raises(RuntimeError, match="row-count mismatch"):
        instance.write_outputs({}, results)

    publish.assert_not_called()
