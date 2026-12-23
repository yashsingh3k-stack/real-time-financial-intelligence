import json
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

import producer.send_test_file as sender


@pytest.fixture
def valid_record():
    now = datetime.now(timezone.utc).isoformat()
    return {
        "event_id": str(uuid.uuid4()),
        "transaction_id": "txn-000000001",
        "customer_id": "cust-00001",
        "event_time": now,
        "ingested_at": now,
        "amount": 1500.50,
        "currency": "INR",
        "merchant_category": "groceries",
        "city": "Bengaluru",
        "channel": "mobile",
        "device_id": "device-00001",
        "transaction_type": "purchase",
    }


@pytest.fixture
def mocked_kafka(monkeypatch):
    producer = MagicMock()
    future = MagicMock()
    producer.send.return_value = future

    constructor = MagicMock(return_value=producer)
    monkeypatch.setattr(sender, "KafkaProducer", constructor)
    monkeypatch.setattr(sender.time, "sleep", MagicMock())

    return producer, constructor


def test_sends_only_valid_records_and_reports_physical_line_numbers(
    tmp_path, valid_record, mocked_kafka, caplog
):
    producer, constructor = mocked_kafka

    invalid_record = dict(valid_record)
    invalid_record["amount"] = 50

    input_file = tmp_path / "transactions.jsonl"
    input_file.write_text(
        "\n".join(
            [
                json.dumps(valid_record),
                "",
                "{invalid json",
                json.dumps(invalid_record),
                json.dumps(valid_record),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    sent, failed = sender.send_file(
        str(input_file),
        "transactions-iso-unit-test",
        "localhost:9092",
        100,
    )

    assert (sent, failed) == (2, 2)
    assert producer.send.call_count == 2
    assert producer.send.call_args_list[0].args[0] == "transactions-iso-unit-test"
    assert producer.send.call_args_list[0].kwargs["value"] == valid_record
    assert producer.flush.called
    assert producer.close.called
    assert constructor.called
    assert "input line 3" in caplog.text
    assert "input line 4" in caplog.text


def test_rejects_production_topic_before_creating_producer(
    tmp_path, mocked_kafka
):
    _, constructor = mocked_kafka
    input_file = tmp_path / "empty.jsonl"
    input_file.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="transactions-iso-"):
        sender.send_file(
            str(input_file),
            "transactions-million",
            "localhost:9092",
            100,
        )

    constructor.assert_not_called()


@pytest.mark.parametrize("rate", [0, -1])
def test_rejects_nonpositive_rate_before_creating_producer(
    tmp_path, mocked_kafka, rate
):
    _, constructor = mocked_kafka
    input_file = tmp_path / "empty.jsonl"
    input_file.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="Rate must be positive"):
        sender.send_file(
            str(input_file),
            "transactions-iso-unit-test",
            "localhost:9092",
            rate,
        )

    constructor.assert_not_called()


def test_missing_file_does_not_create_producer(tmp_path, mocked_kafka):
    _, constructor = mocked_kafka

    with pytest.raises(FileNotFoundError):
        sender.send_file(
            str(tmp_path / "missing.jsonl"),
            "transactions-iso-unit-test",
            "localhost:9092",
            100,
        )

    constructor.assert_not_called()


def test_closes_producer_if_flush_fails(
    tmp_path, mocked_kafka
):
    producer, _ = mocked_kafka
    producer.flush.side_effect = RuntimeError("flush failed")

    input_file = tmp_path / "empty.jsonl"
    input_file.write_text("", encoding="utf-8")

    with pytest.raises(RuntimeError, match="flush failed"):
        sender.send_file(
            str(input_file),
            "transactions-iso-unit-test",
            "localhost:9092",
            100,
        )

    producer.flush.assert_called_once_with(timeout=30)
    producer.close.assert_called_once_with(timeout=10)


def test_closes_producer_if_file_reading_fails(
    tmp_path, mocked_kafka, monkeypatch
):
    producer, _ = mocked_kafka
    input_file = tmp_path / "transactions.jsonl"
    input_file.write_text("", encoding="utf-8")

    class BrokenFile:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def __iter__(self):
            raise OSError("simulated read failure")

    original_open = open

    def controlled_open(path, *args, **kwargs):
        if str(path) == str(input_file):
            return BrokenFile()
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr("builtins.open", controlled_open)

    with pytest.raises(OSError, match="simulated read failure"):
        sender.send_file(
            str(input_file),
            "transactions-iso-unit-test",
            "localhost:9092",
            100,
        )

    producer.flush.assert_called_once_with(timeout=30)
    producer.close.assert_called_once_with(timeout=10)
