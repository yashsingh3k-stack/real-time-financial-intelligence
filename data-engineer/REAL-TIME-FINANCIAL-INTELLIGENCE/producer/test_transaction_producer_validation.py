import uuid
from datetime import datetime, timezone

import pytest

from producer.transaction_producer import TransactionProducer


@pytest.fixture
def producer():
    # Bypass __init__: no Kafka connection or signal registration.
    return object.__new__(TransactionProducer)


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


def test_valid_transaction(producer, valid_record):
    assert producer._validate_transaction(valid_record) is True


@pytest.mark.parametrize("amount", [100, 50000, 100.0, 50000.0])
def test_valid_amount_boundaries(producer, valid_record, amount):
    valid_record["amount"] = amount
    assert producer._validate_transaction(valid_record) is True


@pytest.mark.parametrize("amount", [99.99, 50000.01, True, False, "1000", None, float("nan"), float("inf")])
def test_invalid_amounts(producer, valid_record, amount):
    valid_record["amount"] = amount
    assert producer._validate_transaction(valid_record) is False


@pytest.mark.parametrize(
    "field,value",
    [
        ("transaction_id", "txn-123"),
        ("customer_id", "cust-999999"),
        ("device_id", "device-123"),
        ("event_id", "not-a-uuid"),
    ],
)
def test_invalid_identifiers(producer, valid_record, field, value):
    valid_record[field] = value
    assert producer._validate_transaction(valid_record) is False


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_time", "2026-11-21T10:00:00"),
        ("ingested_at", "not-a-timestamp"),
        ("event_time", "2026-11-21T10:00:00+05:30"),
    ],
)
def test_invalid_timestamps(producer, valid_record, field, value):
    valid_record[field] = value
    assert producer._validate_transaction(valid_record) is False


def test_missing_required_field(producer, valid_record):
    del valid_record["device_id"]
    assert producer._validate_transaction(valid_record) is False


def test_unexpected_field(producer, valid_record):
    valid_record["extra_field"] = "unexpected"
    assert producer._validate_transaction(valid_record) is False


def test_non_dictionary_record(producer):
    assert producer._validate_transaction(["not", "a", "dict"]) is False


@pytest.mark.parametrize(
    "field,value",
    [
        ("currency", "USD"),
        ("merchant_category", "unknown"),
        ("city", "Chennai"),
        ("channel", "ATM"),
        ("transaction_type", "chargeback"),
    ],
)
def test_invalid_enum_values(producer, valid_record, field, value):
    valid_record[field] = value
    assert producer._validate_transaction(valid_record) is False


@pytest.mark.parametrize("field", ["event_id", "transaction_id", "customer_id", "event_time", "ingested_at", "currency", "city", "channel", "device_id", "transaction_type"])
def test_non_string_fields(producer, valid_record, field):
    valid_record[field] = None
    assert producer._validate_transaction(valid_record) is False
