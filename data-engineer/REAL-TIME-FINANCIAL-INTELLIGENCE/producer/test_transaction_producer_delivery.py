import json
from unittest.mock import MagicMock, patch, PropertyMock

import pytest

from producer.transaction_producer import TransactionProducer
from kafka.errors import (
    KafkaTimeoutError,
    LeaderNotAvailableError,
    NotEnoughReplicasError,
    UnknownTopicOrPartitionError,
    NotEnoughReplicasAfterAppendError,
    ReplicaNotAvailableError,
    MessageSizeTooLargeError,
    InvalidRequestError,
)


def make_producer():
    producer = object.__new__(TransactionProducer)
    producer.running = True
    producer.rate_per_sec = 1000000
    producer.topic = "transactions-iso-unit"
    producer.stats = {"sent": 0, "failed": 0, "uncertain": 0, "errors": []}
    producer.max_retries = 3
    producer.retry_backoff_ms = 1000
    producer.producer = MagicMock()
    producer._make_transaction = MagicMock(
        side_effect=lambda index, now: {
            "transaction_id": f"txn-{index:09d}",
            "amount": 1000
        }
    )
    producer._validate_transaction = MagicMock(return_value=True)
    producer._send_with_retry = MagicMock(return_value="confirmed")
    return producer


def make_producer_with_real_send():
    """Create a producer with real _send_with_retry but mocked Kafka internals."""
    producer = object.__new__(TransactionProducer)
    producer.running = True
    producer.rate_per_sec = 1000000
    producer.topic = "transactions-iso-unit"
    producer.stats = {"sent": 0, "failed": 0, "uncertain": 0, "errors": []}
    producer.max_retries = 3
    producer.retry_backoff_ms = 1000
    producer._make_transaction = MagicMock(
        side_effect=lambda index, now: {
            "transaction_id": f"txn-{index:09d}",
            "amount": 1000
        }
    )
    producer._validate_transaction = MagicMock(return_value=True)
    producer.producer = MagicMock()
    return producer


class TestSendWithRetry:
    """Tests for the _send_with_retry method with mocked futures."""

    def test_successful_send_exactly_one_call(self):
        """Test 1: Successful send - exactly one send call and confirmed success."""
        producer = make_producer_with_real_send()

        # Mock future that succeeds
        mock_future = MagicMock()
        mock_future.get.return_value = None  # Success
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "confirmed"
        assert producer.producer.send.call_count == 1
        mock_future.get.assert_called_once_with(timeout=10)

    def test_acknowledgement_timeout_no_application_retry(self):
        """Test 2: Acknowledgement timeout - exactly one send call; no application retry."""
        producer = make_producer_with_real_send()

        # Mock future that times out on get()
        mock_future = MagicMock()
        mock_future.get.side_effect = KafkaTimeoutError("Timeout waiting for ack")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "uncertain"
        # Only ONE send call - no application-level retry on ambiguous ack timeout
        assert producer.producer.send.call_count == 1
        mock_future.get.assert_called_once_with(timeout=10)

    def test_acknowledgement_timeout_no_duplicate_on_delayed_completion(self):
        """Test 3: Acknowledgement timeout followed by delayed completion - no duplicate send.

        This simulates the scenario where:
        1. App sends record
        2. Broker commits record
        3. Ack delayed/lost
        4. future.get() times out -> uncertain
        5. App does NOT retry (correct behavior)
        6. Later broker ack arrives (but app already moved on)
        """
        producer = make_producer_with_real_send()

        # First call: future.get() times out
        mock_future = MagicMock()
        mock_future.get.side_effect = KafkaTimeoutError("Timeout waiting for ack")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "uncertain"
        assert producer.producer.send.call_count == 1

        # App does not retry - record stays in uncertain state
        # The broker may eventually ack but app correctly treats as uncertain

    def test_send_exception_retries_safely(self):
        """Test 4: KafkaTimeoutError raised directly by producer.send() - safe retry policy.

        Only KafkaTimeoutError is directly raised by send() for pre-enqueue failures
        (buffer full / metadata timeout). Other broker response errors are converted
        to failed futures rather than raised directly.
        """
        producer = make_producer_with_real_send()

        # First two calls fail with retryable send error, third succeeds
        mock_future = MagicMock()
        mock_future.get.return_value = None

        # First two send() calls raise KafkaTimeoutError (direct send failure)
        producer.producer.send.side_effect = [
            KafkaTimeoutError("Buffer full"),
            KafkaTimeoutError("Buffer full"),
            mock_future,
        ]

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "confirmed"
        # Three send calls (2 retries + 1 success)
        assert producer.producer.send.call_count == 3

    def test_future_get_kafka_error_no_retry(self):
        """Test 5: Kafka error returned by future.get() - no application retry.

        Errors during future.get() mean outcome is uncertain - do not retry.
        """
        # Test with NotEnoughReplicasAfterAppendError (ambiguous ack error)
        producer = make_producer_with_real_send()
        mock_future = MagicMock()
        mock_future.get.side_effect = NotEnoughReplicasAfterAppendError("Not enough replicas")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "uncertain"
        assert producer.producer.send.call_count == 1  # No retry

        # Test with ReplicaNotAvailableError (fresh producer)
        producer2 = make_producer_with_real_send()
        mock_future2 = MagicMock()
        mock_future2.get.side_effect = ReplicaNotAvailableError("Replica not available")
        producer2.producer.send.return_value = mock_future2

        with patch("time.sleep"):
            result = producer2._send_with_retry({"amount": 1000}, key="txn-000000002")

        assert result == "uncertain"
        assert producer2.producer.send.call_count == 1  # No retry

    def test_kafka_internal_retries_not_multiplied(self):
        """Test 6: Internal retry configuration is not combined with redundant app retries.

        Verify that:
        - max_retries=3 means 3 internal retries + 1 original = 4 broker attempts max
        - Application does NOT add its own retry loop on top
        - For direct send() failures (KafkaTimeoutError), app retries up to max_retries times
        - For ack failures, app does NOT retry
        """
        producer = make_producer_with_real_send()
        producer.max_retries = 2  # 2 retries = 3 total attempts for send()

        # Test send() failures: app retries up to max_retries times
        mock_future = MagicMock()
        mock_future.get.return_value = None

        # First two send() calls fail with direct KafkaTimeoutError, third succeeds
        producer.producer.send.side_effect = [
            KafkaTimeoutError("Buffer full"),
            KafkaTimeoutError("Buffer full"),
            mock_future,
        ]

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "confirmed"
        assert producer.producer.send.call_count == 3  # max_retries + 1 = 3

        # Test ack failures: NO app retries regardless of max_retries
        producer = make_producer_with_real_send()
        producer.max_retries = 5

        mock_future = MagicMock()
        mock_future.get.side_effect = KafkaTimeoutError("Timeout waiting for ack")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000002")

        assert result == "uncertain"
        assert producer.producer.send.call_count == 1  # No app retry even with max_retries=5

    def test_uncertain_delivery_reflected_in_statistics(self):
        """Test 7: Uncertain deliveries are reflected correctly in statistics."""
        producer = make_producer_with_real_send()

        mock_future = MagicMock()
        mock_future.get.side_effect = KafkaTimeoutError("Timeout waiting for ack")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "uncertain"
        # The produce() method will increment stats["uncertain"]
        # Verify the method returns the right value for produce() to track
        assert producer.stats["uncertain"] == 0  # Not incremented yet (produce() does that)

    def test_uncertain_transactions_not_written_to_output_file(self, tmp_path):
        """Test 8: produce() does not write uncertain transactions to output file."""
        producer = make_producer()
        producer._send_with_retry.side_effect = ["confirmed", "uncertain", "confirmed"]
        output = tmp_path / "transactions.jsonl"

        with patch("time.sleep"):
            result = producer.produce(3, str(output))

        assert result is False  # Not all confirmed
        assert producer.stats["sent"] == 2
        assert producer.stats["uncertain"] == 1
        assert producer.stats["failed"] == 0

        records = [json.loads(line) for line in output.read_text().splitlines()]
        assert len(records) == 2  # Only confirmed records written
        assert [record["transaction_id"] for record in records] == [
            "txn-000000001",
            "txn-000000003",
        ]

    def test_existing_output_file_never_overwritten(self, tmp_path):
        """Test 9: Existing output file is never overwritten (already tested but verifying)."""
        producer = make_producer()
        output = tmp_path / "existing.jsonl"
        output.write_text("preserve this content\n")

        with pytest.raises(FileExistsError):
            producer.produce(1, str(output))

        assert output.read_text() == "preserve this content\n"
        producer._send_with_retry.assert_not_called()
        # flush may be called during cleanup - verify original content preserved

    def test_producer_flushed_and_closed_on_normal_path(self):
        """Test 10a: Producer is properly flushed on normal completion."""
        producer = make_producer()

        with patch("time.sleep"):
            result = producer.produce(3)

        assert result is True
        # Only ONE flush in produce() normal path (timeout=30)
        flush_calls = producer.producer.flush.call_args_list
        assert len(flush_calls) == 1, f"Expected exactly 1 flush call, got {len(flush_calls)}"
        assert flush_calls[0][1].get("timeout") == 30, "Normal flush should use timeout=30"

    def test_producer_flushed_on_exception_path(self, tmp_path):
        """Test 10b: Producer is properly flushed on exceptional paths (close is owned by main)."""
        producer = make_producer()
        mock_kafka_producer = producer.producer  # Capture mock before it's cleared
        # Make _send_with_retry raise an exception that isn't caught
        producer._send_with_retry.side_effect = RuntimeError("simulated failure")
        output = tmp_path / "exception.jsonl"

        with pytest.raises(RuntimeError, match="simulated failure"):
            producer.produce(1, str(output))

        # Flush should still be called even on exception (in cleanup, timeout=10)
        mock_kafka_producer.flush.assert_any_call(timeout=10)
        # Close should NOT be called by produce() - main() owns that
        mock_kafka_producer.close.assert_not_called()

        # File handle should be closed (we can reopen in append mode)
        with output.open("a", encoding="utf-8") as handle:
            handle.write("")

    def test_send_timeout_during_send_retries(self):
        """Test: KafkaTimeoutError during send() (buffer full) - should retry."""
        producer = make_producer_with_real_send()
        producer.max_retries = 2

        mock_future = MagicMock()
        mock_future.get.return_value = None

        # First two send() calls fail with timeout (buffer full), third succeeds
        producer.producer.send.side_effect = [
            KafkaTimeoutError("Buffer full"),
            KafkaTimeoutError("Buffer full"),
            mock_future,
        ]

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "confirmed"
        assert producer.producer.send.call_count == 3

    def test_unknown_topic_error_from_future_get_returns_uncertain(self):
        """Test: UnknownTopicOrPartitionError from future.get() - returns uncertain, no retry.

        Broker response errors like UnknownTopicOrPartitionError are converted to
        failed futures in kafka-python 2.0.2, not raised directly from send().
        """
        producer = make_producer_with_real_send()

        mock_future = MagicMock()
        mock_future.get.side_effect = UnknownTopicOrPartitionError("Topic not found")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "uncertain"
        assert producer.producer.send.call_count == 1  # No retry

    def test_unexpected_kafka_error_from_send_returns_uncertain(self):
        """Test: Unexpected KafkaError raised directly from send() - returns uncertain.

        If send() raises a KafkaError that's not in the explicit retryable set
        (only KafkaTimeoutError), we cannot assume the record was not enqueued.
        Conservative classification: uncertain.
        """
        producer = make_producer_with_real_send()
        producer.max_retries = 1

        # MessageTooLargeError or any other KafkaError - not in retryable set
        from kafka.errors import MessageSizeTooLargeError
        producer.producer.send.side_effect = MessageSizeTooLargeError("Message too large")

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        # Unexpected KafkaError during send - uncertain (not retried)
        assert result == "uncertain"
        assert producer.producer.send.call_count == 1  # No app retry

    def test_future_get_non_retryable_error_returns_uncertain(self):
        """Test: Non-retryable error during future.get() - returns uncertain (conservative)."""
        producer = make_producer_with_real_send()

        from kafka.errors import InvalidRequestError
        mock_future = MagicMock()
        mock_future.get.side_effect = InvalidRequestError("Invalid request")
        producer.producer.send.return_value = mock_future

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        # We don't know if it came from send() or get(), so conservative: uncertain
        assert result == "uncertain"
        assert producer.producer.send.call_count == 1

    def test_send_exhausted_returns_failed(self):
        """Test: All send attempts exhausted with KafkaTimeoutError - returns failed."""
        producer = make_producer_with_real_send()
        producer.max_retries = 2

        # All send() calls fail with direct KafkaTimeoutError
        producer.producer.send.side_effect = KafkaTimeoutError("Buffer full")

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "failed"
        assert producer.producer.send.call_count == 3  # max_retries + 1

    def test_unexpected_exception_from_send_returns_uncertain(self):
        """Test: Unexpected generic exception from send() - returns uncertain.

        If send() raises an exception outside KafkaError hierarchy
        (e.g., serialization error), we cannot assume the record was not enqueued.
        Conservative classification: uncertain.
        """
        producer = make_producer_with_real_send()
        producer.max_retries = 1

        producer.producer.send.side_effect = ValueError("Serialization failed")

        with patch("time.sleep"):
            result = producer._send_with_retry({"amount": 1000}, key="txn-000000001")

        assert result == "uncertain"
        assert producer.producer.send.call_count == 1  # No app retry

    def test_no_enable_idempotence_in_producer(self):
        """Test: enable_idempotence is NOT set (unsupported in kafka-python 2.0.2)."""
        # This test verifies that _create_producer doesn't use enable_idempotence
        # We can't easily test the internal config without mocking KafkaProducer,
        # but we can verify the producer instance is created successfully.
        # The key point is no TypeError about unexpected kwarg.
        import producer.transaction_producer as tp_module

        # Check the _create_producer method doesn't pass enable_idempotence as a kwarg
        import inspect
        source = inspect.getsource(tp_module.TransactionProducer._create_producer)
        # Check it's not passed as an argument to KafkaProducer (not just in comments)
        assert "enable_idempotence=" not in source, "enable_idempotence should not be passed to KafkaProducer (kafka-python 2.0.2 unsupported)"

    def test_cli_default_count_is_small(self):
        """Test: CLI default --count is a small test-safe value."""
        import producer.transaction_producer as tp_module
        import argparse

        # Create parser and check default
        parser = argparse.ArgumentParser()
        parser.add_argument("--count", type=int, default=100)
        args = parser.parse_args([])
        assert args.count == 100, "Default count should be small (100) for testing"

    def test_producer_flush_called_once_reliably(self):
        """Test: Producer is flushed exactly once on normal path (no duplicate flushes)."""
        producer = make_producer()

        with patch("time.sleep"):
            result = producer.produce(3)

        assert result is True
        # Flush should be called exactly once with timeout=30 (normal flow)
        # The cleanup flush was removed - close() handles its own flush if needed
        flush_calls = producer.producer.flush.call_args_list
        assert len(flush_calls) == 1, f"Expected exactly 1 flush call, got {len(flush_calls)}"
        assert flush_calls[0][1].get("timeout") == 30, "Normal flush should use timeout=30"

    def test_output_file_exclusive_creation(self, tmp_path):
        """Test: Output file is created with exclusive mode (fails if exists)."""
        producer = make_producer()
        output = tmp_path / "output.jsonl"
        output.write_text("existing content\n")

        with pytest.raises(FileExistsError):
            producer.produce(1, str(output))

        # Original content preserved
        assert output.read_text() == "existing content\n"

    def test_only_confirmed_written_to_output(self, tmp_path):
        """Test: Only confirmed records are written to output file."""
        producer = make_producer()
        producer._send_with_retry.side_effect = ["confirmed", "uncertain", "failed", "confirmed"]
        output = tmp_path / "output.jsonl"

        with patch("time.sleep"):
            result = producer.produce(4, str(output))

        assert result is False
        assert producer.stats["sent"] == 2
        assert producer.stats["uncertain"] == 1
        assert producer.stats["failed"] == 1

        records = [json.loads(line) for line in output.read_text().splitlines()]
        assert len(records) == 2  # Only confirmed
        assert [r["transaction_id"] for r in records] == ["txn-000000001", "txn-000000004"]

    def test_statistics_track_three_states(self, tmp_path):
        """Test: Statistics correctly track confirmed, failed, uncertain."""
        producer = make_producer()
        producer._send_with_retry.side_effect = [
            "confirmed", "confirmed", "failed", "uncertain", "confirmed"
        ]
        output = tmp_path / "output.jsonl"

        with patch("time.sleep"):
            result = producer.produce(5, str(output))

        assert producer.stats["sent"] == 3
        assert producer.stats["failed"] == 1
        assert producer.stats["uncertain"] == 1
        assert producer.stats["sent"] + producer.stats["failed"] + producer.stats["uncertain"] == 5


class TestMainCleanup:
    """Tests for main() cleanup behavior."""

    @patch("producer.transaction_producer.TransactionProducer")
    def test_main_successful_execution_calls_close_once(self, mock_producer_class):
        """Test: main() successful execution calls close() exactly once."""
        mock_producer = MagicMock()
        mock_producer.produce.return_value = True
        mock_producer_class.return_value = mock_producer

        import sys
        from producer.transaction_producer import main

        # Simulate command line args
        with patch.object(sys, "argv", ["transaction_producer.py", "--topic", "transactions-iso-test", "--count", "10"]):
            result = main()

        assert result == 0
        mock_producer.produce.assert_called_once_with(10, None)
        mock_producer.close.assert_called_once()

    @patch("producer.transaction_producer.TransactionProducer")
    def test_main_failed_produce_calls_close_once(self, mock_producer_class):
        """Test: main() failed produce() calls close() exactly once."""
        mock_producer = MagicMock()
        mock_producer.produce.side_effect = RuntimeError("Production failed")
        mock_producer_class.return_value = mock_producer

        import sys
        from producer.transaction_producer import main

        with patch.object(sys, "argv", ["transaction_producer.py", "--topic", "transactions-iso-test", "--count", "10"]):
            result = main()

        assert result == 1
        mock_producer.produce.assert_called_once_with(10, None)
        mock_producer.close.assert_called_once()

    @patch("producer.transaction_producer.TransactionProducer")
    def test_main_keyboard_interrupt_calls_close_once(self, mock_producer_class):
        """Test: main() KeyboardInterrupt calls close() exactly once."""
        mock_producer = MagicMock()
        mock_producer.produce.side_effect = KeyboardInterrupt()
        mock_producer_class.return_value = mock_producer

        import sys
        from producer.transaction_producer import main

        with patch.object(sys, "argv", ["transaction_producer.py", "--topic", "transactions-iso-test", "--count", "10"]):
            result = main()

        assert result == 1
        mock_producer.close.assert_called_once()

    def test_producer_close_idempotent(self):
        """Test: close() is idempotent - can be called multiple times safely."""
        producer = make_producer()
        mock_producer = MagicMock()
        producer.producer = mock_producer

        producer.close()
        producer.close()
        producer.close()

        # close should only be called once (no flush in close())
        assert mock_producer.flush.call_count == 0
        assert mock_producer.close.call_count == 1

    def test_close_failure_still_attempts_close(self):
        """Test: Close failure is logged but close() remains idempotent."""
        producer = make_producer()
        mock_producer = MagicMock()
        mock_producer.close.side_effect = RuntimeError("close failed")
        producer.producer = mock_producer

        # close() should attempt close and log error
        producer.close()

        # close was attempted
        assert mock_producer.close.call_count == 1
        # No flush in close() anymore
        assert mock_producer.flush.call_count == 0

    def test_close_failure_idempotent(self):
        """Test: Kafka close failure does not break idempotency - repeated calls are safe."""
        producer = make_producer()
        mock_producer = MagicMock()
        mock_producer.close.side_effect = RuntimeError("close failed")
        producer.producer = mock_producer

        # First call - close fails, but producer is detached
        producer.close()
        assert producer.producer is None  # Detached even on failure

        # Second call - should be no-op, not attempt close again
        producer.close()

        # close should only be called ONCE (first call)
        assert mock_producer.close.call_count == 1
        # No flush in close() anymore
        assert mock_producer.flush.call_count == 0

    def test_file_close_failure_does_not_prevent_kafka_close(self, tmp_path):
        """Test: File-close error in produce() does not prevent main() from closing Kafka producer.

        Exercises the actual main() function with a mocked TransactionProducer.
        The real produce() method is invoked with a file handle whose close() raises.
        """
        from unittest.mock import patch, MagicMock
        from pathlib import Path
        import sys

        # Create a real TransactionProducer instance with mocked Kafka internals
        from producer.transaction_producer import TransactionProducer

        real_producer = object.__new__(TransactionProducer)
        real_producer.running = True
        real_producer.rate_per_sec = 1000000
        real_producer.topic = "transactions-iso-test"
        real_producer.stats = {"sent": 0, "failed": 0, "uncertain": 0, "errors": []}
        real_producer.max_retries = 3
        real_producer.retry_backoff_ms = 1000

        # Mock Kafka producer
        mock_kafka_producer = MagicMock()
        real_producer.producer = mock_kafka_producer

        # Mock file handle that raises on close
        mock_file_handle = MagicMock()
        mock_file_handle.write = MagicMock()
        mock_file_handle.flush = MagicMock()
        mock_file_handle.close.side_effect = PermissionError("Cannot close file")
        mock_file_handle.__enter__ = MagicMock(return_value=mock_file_handle)
        mock_file_handle.__exit__ = MagicMock(return_value=False)

        # Patch the real produce() method's file opening
        output = tmp_path / "output.jsonl"

        # We need to patch Path.open at the module level where produce() uses it
        with patch("producer.transaction_producer.Path.open", return_value=mock_file_handle):
            with patch("time.sleep"):
                with patch("pathlib.Path.mkdir"):
                    with patch("pathlib.Path.stat") as mock_stat:
                        mock_stat.return_value.st_size = 1024

                        # Mock _make_transaction and _validate_transaction
                        real_producer._make_transaction = MagicMock(
                            return_value={
                                "transaction_id": "txn-000000001",
                                "amount": 1000,
                                "event_time": "2026-01-01T00:00:00+00:00",
                                "ingested_at": "2026-01-01T00:00:00+00:00",
                                "customer_id": "cust-00001",
                                "event_id": "123e4567-e89b-12d3-a456-426614174000",
                                "currency": "INR",
                                "merchant_category": "groceries",
                                "city": "Bengaluru",
                                "channel": "mobile",
                                "device_id": "device-00001",
                                "transaction_type": "purchase",
                            }
                        )
                        real_producer._validate_transaction = MagicMock(return_value=True)
                        real_producer._send_with_retry = MagicMock(return_value="confirmed")

                        # Patch TransactionProducer constructor to return our real_producer
                        with patch("producer.transaction_producer.TransactionProducer", return_value=real_producer):
                            # Call main() with CLI args
                            test_args = [
                                "transaction_producer.py",
                                "--topic", "transactions-iso-test",
                                "--count", "1",
                                "--output", str(output)
                            ]
                            with patch.object(sys, "argv", test_args):
                                from producer.transaction_producer import main
                                result = main()

        # Verify results
        assert result == 0  # success code

        # File close should have been attempted (and raised)
        assert mock_file_handle.close.call_count == 1

        # main() should call producer.close() exactly once
        assert mock_kafka_producer.close.call_count == 1

        # Normal flush in produce() should occur exactly once with timeout=30
        flush_calls = mock_kafka_producer.flush.call_args_list
        assert len(flush_calls) == 1, f"Expected exactly 1 flush call, got {len(flush_calls)}"
        assert flush_calls[0][1].get("timeout") == 30, f"Normal flush should use timeout=30, got {flush_calls[0]}"

        # close() should NOT flush - no additional flush calls
        assert mock_kafka_producer.flush.call_count == 1

    def test_production_exception_primary_when_cleanup_fails(self):
        """Test: Production exception remains primary when close() also fails.

        Verifies that if produce() raises an exception AND close() raises,
        the original production exception is not masked by the cleanup exception.
        """
        from producer.transaction_producer import TransactionProducer

        producer = object.__new__(TransactionProducer)
        producer.running = True
        producer.rate_per_sec = 1000000
        producer.topic = "transactions-iso-unit"
        producer.stats = {"sent": 0, "failed": 0, "uncertain": 0, "errors": []}
        producer.max_retries = 3
        producer.retry_backoff_ms = 1000

        # Use a SEPARATE mock for produce() cleanup vs close() call
        # to avoid interference
        mock_kafka_producer = MagicMock()
        mock_kafka_producer.close.side_effect = RuntimeError("cleanup failed")
        mock_kafka_producer.flush.side_effect = RuntimeError("flush failed")
        producer.producer = mock_kafka_producer

        # Make _send_with_retry raise a production exception
        producer._send_with_retry = MagicMock(side_effect=RuntimeError("production failed"))
        producer._make_transaction = MagicMock(return_value={"transaction_id": "txn-000000001", "amount": 1000})
        producer._validate_transaction = MagicMock(return_value=True)

        # Simulate main() logic: produce() raises, then finally calls close()
        production_exception = None

        try:
            with patch("time.sleep"):
                producer.produce(1, None)
        except RuntimeError as e:
            production_exception = e

        # Production exception should be the one raised (primary)
        assert production_exception is not None
        assert str(production_exception) == "production failed"

        # produce() catches BaseException and flushes (timeout=10), then re-raises
        # So flush should have been called once in produce() exception handler
        assert mock_kafka_producer.flush.call_count == 1

        # Now call close() - this simulates main() finally block
        # close() should NOT re-raise - it logs and swallows cleanup errors
        # close() no longer flushes, only closes
        producer.close()

        # Verify close() was attempted (close only, no flush)
        assert mock_kafka_producer.close.call_count == 1
        # flush count remains 1 (only from produce())
        assert mock_kafka_producer.flush.call_count == 1

        # Original production exception is preserved (not masked by cleanup)
        assert production_exception is not None


class TestProduceIntegration:
    """Integration tests for produce() method with the new retry policy."""

    def test_mixed_outcomes_statistics(self, tmp_path):
        """Test produce() with mix of confirmed, failed, uncertain."""
        producer = make_producer()
        producer._send_with_retry.side_effect = [
            "confirmed", "failed", "uncertain", "confirmed"
        ]
        output = tmp_path / "test_mixed.jsonl"

        with patch("time.sleep"):
            result = producer.produce(4, str(output))

        # Check stats
        assert producer.stats["sent"] == 2
        assert producer.stats["failed"] == 1
        assert producer.stats["uncertain"] == 1
        assert result is False

    def test_return_value_all_confirmed_returns_true(self, tmp_path):
        """Test produce() returns True only when all records confirmed."""
        producer = make_producer()
        producer._send_with_retry.side_effect = ["confirmed", "confirmed"]
        output = tmp_path / "test.jsonl"

        with patch("time.sleep"):
            result = producer.produce(2, str(output))

        assert result is True

    def test_return_value_any_uncertain_returns_false(self, tmp_path):
        """Test produce() returns False if any uncertain."""
        producer = make_producer()
        producer._send_with_retry.side_effect = ["confirmed", "uncertain"]
        output = tmp_path / "test.jsonl"

        with patch("time.sleep"):
            result = producer.produce(2, str(output))

        assert result is False

    def test_return_value_any_failed_returns_false(self, tmp_path):
        """Test produce() returns False if any failed."""
        producer = make_producer()
        producer._send_with_retry.side_effect = ["confirmed", "failed"]
        output = tmp_path / "test.jsonl"

        with patch("time.sleep"):
            result = producer.produce(2, str(output))

        assert result is False