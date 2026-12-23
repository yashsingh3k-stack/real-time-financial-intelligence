#!/usr/bin/env python3
"""
Production-ready Kafka Transaction Producer
- Schema validation
- Configurable volume and rate
- Reliable Kafka publishing with retries
- Graceful shutdown
- Structured logging
"""

import argparse
import json
import logging
import math
import re
import random
import signal
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Any, Optional

from kafka import KafkaProducer
from kafka.errors import (
    KafkaError,
    KafkaTimeoutError,
    LeaderNotAvailableError,
    NotEnoughReplicasError,
    NotEnoughReplicasAfterAppendError,
    ReplicaNotAvailableError,
    UnknownTopicOrPartitionError,
)

# Schema definition (matches Spark streaming schema)
TRANSACTION_SCHEMA = {
    "type": "object",
    "required": [
        "event_id", "transaction_id", "customer_id", "event_time",
        "ingested_at", "amount", "currency", "merchant_category",
        "city", "channel", "device_id", "transaction_type"
    ],
    "properties": {
        "event_id": {"type": "string", "format": "uuid"},
        "transaction_id": {"type": "string", "pattern": "^txn-\\d{9}$"},
        "customer_id": {"type": "string", "pattern": "^cust-\\d{5}$"},
        "event_time": {"type": "string", "format": "date-time"},
        "ingested_at": {"type": "string", "format": "date-time"},
        "amount": {"type": "number", "minimum": 100, "maximum": 50000},
        "currency": {"type": "string", "enum": ["INR"]},
        "merchant_category": {"type": "string", "enum": ["groceries", "electronics", "fuel", "travel", "restaurants"]},
        "city": {"type": "string", "enum": ["Bengaluru", "Mumbai", "Delhi", "Pune", "Hyderabad"]},
        "channel": {"type": "string", "enum": ["mobile", "web", "pos"]},
        "device_id": {"type": "string", "pattern": "^device-\\d{5}$"},
        "transaction_type": {"type": "string", "enum": ["purchase", "refund"]}
    }
}

CITIES = ["Bengaluru", "Mumbai", "Delhi", "Pune", "Hyderabad"]
CATEGORIES = ["groceries", "electronics", "fuel", "travel", "restaurants"]
CHANNELS = ["mobile", "web", "pos"]
TRANSACTION_TYPES = ["purchase", "refund"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s"
)
logger = logging.getLogger("transaction_producer")


def validate_transaction(record: Dict[str, Any]) -> bool:
    """Validate a transaction against the canonical transaction schema."""
    try:
        if not isinstance(record, dict):
            logger.error("Transaction must be a JSON object")
            return False

        required_fields = set(TRANSACTION_SCHEMA["required"])
        actual_fields = set(record)

        missing = required_fields - actual_fields
        unexpected = actual_fields - required_fields

        if missing:
            logger.error("Missing required fields: %s", sorted(missing))
            return False

        if unexpected:
            logger.error("Unexpected fields: %s", sorted(unexpected))
            return False

        string_fields = required_fields - {"amount"}
        for field in string_fields:
            if not isinstance(record[field], str):
                logger.error("Field %s must be a string", field)
                return False

        event_id = record["event_id"]
        try:
            parsed_uuid = uuid.UUID(event_id)
            if parsed_uuid.version != 4 or str(parsed_uuid) != event_id:
                raise ValueError("Expected canonical UUID v4")
        except (ValueError, AttributeError):
            logger.error("Invalid event_id: expected canonical UUID v4")
            return False

        patterns = {
            "transaction_id": r"txn-\d{9}",
            "customer_id": r"cust-\d{5}",
            "device_id": r"device-\d{5}",
        }

        for field, pattern in patterns.items():
            if re.fullmatch(pattern, record[field]) is None:
                logger.error("Invalid %s format: %s", field, record[field])
                return False

        for field in ("event_time", "ingested_at"):
            try:
                timestamp = datetime.fromisoformat(
                    record[field].replace("Z", "+00:00")
                )
                if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                    raise ValueError("Timezone information is required")
                if timestamp.utcoffset().total_seconds() != 0:
                    raise ValueError("Timestamp must be UTC")
            except ValueError:
                logger.error("Invalid UTC ISO-8601 timestamp in %s", field)
                return False

        amount = record["amount"]
        if (
            isinstance(amount, bool)
            or not isinstance(amount, (int, float))
            or not math.isfinite(amount)
            or not 100 <= amount <= 50000
        ):
            logger.error("Invalid transaction amount: %r", amount)
            return False

        allowed_values = {
            "currency": {"INR"},
            "merchant_category": set(CATEGORIES),
            "city": set(CITIES),
            "channel": set(CHANNELS),
            "transaction_type": set(TRANSACTION_TYPES),
        }

        for field, allowed in allowed_values.items():
            if record[field] not in allowed:
                logger.error("Invalid %s: %r", field, record[field])
                return False

        return True

    except Exception:
        logger.exception("Unexpected transaction validation error")
        return False


class TransactionProducer:
    """
    Kafka transaction producer with explicit retry semantics.

    Retry boundary:
    - Application-level retries ONLY for verified pre-enqueue transient failures
      (send() exceptions that mean the record was never queued to the broker).
    - Kafka's internal sender retries handle broker-side transient errors
      (leader election, replica sync) up to the configured `retries` limit.
    - Application does NOT retry on ambiguous outcomes (future.get() errors).

    Delivery outcomes:
    - "confirmed": broker acknowledged the record (future.get() succeeded)
    - "failed": definite failure after exhausting pre-enqueue retries
    - "uncertain": delivery outcome cannot be established (future.get() error)
      Application NEVER retries uncertain deliveries.
    """

    # Error classes that are safe to retry during send() - these mean the
    # record was never transmitted to the broker (pre-enqueue failures).
    # These are a narrow, explicitly verified set.
    # Only KafkaTimeoutError is directly raised by send() for pre-enqueue failures
    # (buffer full / metadata timeout). Broker response errors like
    # LeaderNotAvailableError, NotEnoughReplicasError, UnknownTopicOrPartitionError
    # are converted to failed futures rather than raised directly.
    _RETRYABLE_SEND_ERRORS = (
        KafkaTimeoutError,
    )

    # Error classes where the broker may have received the record but
    # acknowledgement failed - these are NOT safe to retry at application level.
    # The broker may have committed the record; retrying risks duplicates.
    # Kafka's internal retries (configured via retries=) handle transient
    # broker-side failures before the ack is sent to the client.
    _AMBIGUOUS_ACK_ERRORS = (
        KafkaTimeoutError,  # timeout waiting for ack
        NotEnoughReplicasAfterAppendError,
        ReplicaNotAvailableError,
        LeaderNotAvailableError,  # can also occur during ack wait
    )

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: Optional[str] = None,
        rate_per_sec: int = 1000,
        max_retries: int = 3,
        retry_backoff_ms: int = 1000,
    ):
        if not topic or not topic.startswith("transactions-iso-"):
            raise ValueError("An explicit transactions-iso- topic is required")
        if not bootstrap_servers:
            raise ValueError("bootstrap_servers must not be empty")
        if rate_per_sec < 1:
            raise ValueError("rate_per_sec must be positive")
        if max_retries < 0:
            raise ValueError("max_retries cannot be negative")
        if retry_backoff_ms < 0:
            raise ValueError("retry_backoff_ms cannot be negative")

        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.rate_per_sec = rate_per_sec
        self.max_retries = max_retries
        self.retry_backoff_ms = retry_backoff_ms
        self.running = True
        self.stats = {
            "sent": 0,
            "failed": 0,
            "uncertain": 0,
            "errors": []
        }

        # Signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        self.producer = self._create_producer()

    def _create_producer(self) -> KafkaProducer:
        """Create Kafka producer with reliability settings.

        No enable_idempotence - not supported in kafka-python 2.0.2.
        max_in_flight_requests_per_connection=1 ensures ordering when retries occur.
        """
        return KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=self.max_retries,
            retry_backoff_ms=self.retry_backoff_ms,
            max_in_flight_requests_per_connection=1,
            compression_type="gzip",
            linger_ms=5,
            batch_size=16384,
            buffer_memory=33554432,
            request_timeout_ms=30000,
        )

    def _signal_handler(self, signum, frame):
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.running = False

    def _make_transaction(self, index: int, now: datetime) -> Dict[str, Any]:
        """Generate a single transaction record."""
        event_time = now - timedelta(
            seconds=random.randint(0, 90 * 24 * 60 * 60)
        )
        return {
            "event_id": str(uuid.uuid4()),
            "transaction_id": f"txn-{index:09d}",
            "customer_id": f"cust-{random.randint(1, 20000):05d}",
            "event_time": event_time.isoformat(),
            "ingested_at": datetime.now(timezone.utc).isoformat(),
            "amount": round(random.uniform(100, 50000), 2),
            "currency": "INR",
            "merchant_category": random.choice(CATEGORIES),
            "city": random.choice(CITIES),
            "channel": random.choice(CHANNELS),
            "device_id": f"device-{random.randint(1, 10000):05d}",
            "transaction_type": random.choices(
                TRANSACTION_TYPES, weights=[80, 20], k=1
            )[0],
        }

    def _validate_transaction(self, record: Dict[str, Any]) -> bool:
        """Delegate to the shared transaction validator."""
        return validate_transaction(record)

    def _send_with_retry(self, record: Dict[str, Any], key: Optional[str] = None) -> str:
        """Send record with safe retry policy.

        Returns:
            "confirmed" - broker acknowledged the record
            "failed"    - definite failure (record not sent, non-retryable error)
            "uncertain" - acknowledgement timeout/error (record may be on broker)

        Retry policy:
        - Retry ONLY on verified pre-enqueue transient send() failures.
        - DO NOT retry on future.get() exceptions (outcome uncertain).
        - Let Kafka internal retries handle broker-side transient failures.
        """
        total_attempts = self.max_retries + 1

        for attempt in range(total_attempts):
            future = None
            try:
                # Step 1: send() - exceptions here mean record was NOT sent to broker
                future = self.producer.send(
                    self.topic,
                    key=key,
                    value=record
                )
            except self._RETRYABLE_SEND_ERRORS as e:
                # Exception from send() - record was not sent to broker.
                # Safe to retry with backoff.
                logger.warning(
                    f"Transaction {key}: send failed (attempt {attempt + 1}/{total_attempts}): {e}"
                )
                if attempt < total_attempts - 1:
                    import time
                    time.sleep(self.retry_backoff_ms / 1000)
                continue
            except KafkaError as e:
                # Other Kafka errors during send - NOT application-retried.
                # In kafka-python 2.0.2, broker response errors are converted to
                # failed futures rather than raised from send(). If one IS raised
                # directly, we cannot assume the record was not enqueued.
                logger.error(
                    f"Transaction {key}: send raised KafkaError (treating as uncertain): {e}"
                )
                return "uncertain"
            except Exception as e:
                # Unexpected error during send (serialization, etc.) - NOT retried.
                # If send() raises an unexpected exception, we cannot assume
                # the record was not enqueued.
                logger.exception(
                    f"Transaction {key}: unexpected send error - outcome uncertain"
                )
                return "uncertain"

            # Step 2: future.get() - exceptions here mean outcome is UNCERTAIN
            # The broker may have committed the record; DO NOT RETRY
            try:
                future.get(timeout=10)
                logger.debug(f"Transaction {key}: confirmed delivery")
                return "confirmed"
            except self._AMBIGUOUS_ACK_ERRORS as e:
                # Exception from future.get() - record may have been committed.
                # DO NOT RETRY. Outcome is ambiguous.
                logger.warning(
                    f"Transaction {key}: acknowledgement uncertain - {type(e).__name__}: {e}"
                )
                return "uncertain"
            except KafkaError as e:
                # Other Kafka errors during ack wait - treat as uncertain
                logger.warning(
                    f"Transaction {key}: acknowledgement uncertain - {type(e).__name__}: {e}"
                )
                return "uncertain"
            except Exception as e:
                # Unexpected error during ack wait - treat as uncertain
                logger.exception(
                    f"Transaction {key}: unexpected ack error - outcome uncertain"
                )
                return "uncertain"

        # All send attempts exhausted - definite failure
        logger.error(f"Transaction {key}: send failed after {total_attempts} attempts")
        return "failed"

    def produce(self, count: int, output_file: Optional[str] = None) -> bool:
        """Produce transactions and optionally save Kafka-acknowledged records."""
        if count < 1:
            raise ValueError("count must be positive")

        # Statistics belong to this production run.
        self.stats = {
            "sent": 0,
            "failed": 0,
            "uncertain": 0,
            "errors": []
        }

        file_handle = None
        output_path = Path(output_file) if output_file else None
        started_production = False

        try:
            if output_path is not None:
                output_path.parent.mkdir(parents=True, exist_ok=True)
                # Exclusive creation prevents accidental truncation.
                file_handle = output_path.open("x", encoding="utf-8")

            now = datetime.now(timezone.utc)
            interval = 1.0 / self.rate_per_sec

            logger.info(
                "Starting production: %s transactions at %s/sec to topic '%s'",
                count, self.rate_per_sec, self.topic
            )

            for index in range(1, count + 1):
                if not self.running:
                    logger.info("Shutdown requested, stopping production")
                    break

                record = self._make_transaction(index, now)

                if not self._validate_transaction(record):
                    self.stats["failed"] += 1
                    self.stats["errors"].append(
                        f"Validation failed for index {index}"
                    )
                    continue

                # Mark that production has started (we attempted to send at least one record)
                if not started_production:
                    started_production = True

                result = self._send_with_retry(
                    record, key=record["transaction_id"]
                )

                if result == "confirmed":
                    self.stats["sent"] += 1

                    # Persist only after Kafka delivery is confirmed.
                    if file_handle is not None:
                        file_handle.write(
                            json.dumps(record, separators=(",", ":")) + "\n"
                        )
                elif result == "uncertain":
                    self.stats["uncertain"] += 1
                    self.stats["errors"].append(
                        f"Delivery uncertain for index {index} (transaction_id: {record['transaction_id']})"
                    )
                    # Do NOT write to output file - outcome is ambiguous
                else:  # "failed"
                    self.stats["failed"] += 1
                    self.stats["errors"].append(
                        f"Send failed for index {index} after retries (transaction_id: {record['transaction_id']})"
                    )

                if index % 100_000 == 0:
                    logger.info(
                        "Progress: %s/%s sent=%s failed=%s uncertain=%s",
                        f"{index:,}", f"{count:,}",
                        self.stats["sent"], self.stats["failed"], self.stats["uncertain"]
                    )

                if interval > 0:
                    import time
                    time.sleep(interval)

            if started_production:
                logger.info("Flushing producer...")
                self.producer.flush(timeout=30)

            if file_handle is not None:
                file_handle.flush()
                size_mb = output_path.stat().st_size / (1024 * 1024)
                logger.info("File written: %s (%.2f MB)", output_path, size_mb)

            logger.info(
                "Production complete: sent=%s, failed=%s, uncertain=%s",
                self.stats["sent"], self.stats["failed"], self.stats["uncertain"]
            )

            if self.stats["failed"] > 0 or self.stats["uncertain"] > 0:
                logger.warning("Errors: %s", self.stats["errors"][:10])

            # Success = all records confirmed, no failures, no uncertainties
            success = self.running and self.stats["failed"] == 0 and self.stats["uncertain"] == 0 and self.stats["sent"] == count

            return success

        except BaseException:
            # On ANY exception (including KeyboardInterrupt), attempt cleanup flush
            if started_production and self.producer:
                try:
                    self.producer.flush(timeout=10)
                except Exception:
                    logger.exception("Error during producer flush on close")
            raise
        finally:
            # Always close file handle - file-close errors must not prevent Kafka cleanup
            if file_handle is not None:
                try:
                    file_handle.close()
                except Exception:
                    logger.exception("Error closing output file")
            # Do NOT close Kafka producer here - main() owns final closure

    def close(self):
        """Close producer cleanly - idempotent, safe to call multiple times.

        Does NOT flush - flush is owned by produce(). Only attempts close.
        Even if close raises, we detach self.producer so subsequent
        calls are no-ops. Cleanup exceptions are logged but not re-raised
        to avoid masking the original production exception from main().
        """
        # Capture reference and detach immediately for idempotency
        kafka_producer = self.producer
        if kafka_producer is None:
            return  # Already closed, no-op

        self.producer = None  # Detach first - ensures idempotency even if close fails

        try:
            try:
                kafka_producer.close(timeout=10)
            except Exception:
                logger.exception("Error during producer close")
            else:
                logger.info("Producer closed")

        except Exception:
            # Should not reach here (inner exceptions caught), but safety net
            logger.exception("Unexpected error during producer cleanup")


def build_parser():
    parser = argparse.ArgumentParser(description="Produce synthetic financial transactions to Kafka")
    parser.add_argument("--count", type=int, default=100, help="Number of transactions to generate")
    parser.add_argument("--rate", type=int, default=1000, help="Transactions per second")
    parser.add_argument(
        "--topic",
        required=True,
        help="Isolated Kafka topic (must start with transactions-iso-)",
    )
    parser.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    parser.add_argument("--output", help="Also write to JSONL file")
    parser.add_argument("--retries", type=int, default=3, help="Max retries per message")
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()

    if args.count < 1:
        parser.error("--count must be positive")
    if args.rate < 1:
        parser.error("--rate must be positive")
    if args.retries < 0:
        parser.error("--retries cannot be negative")

    producer = None
    try:
        producer = TransactionProducer(
            bootstrap_servers=args.bootstrap,
            topic=args.topic,
            rate_per_sec=args.rate,
            max_retries=args.retries,
        )
        success = producer.produce(args.count, args.output)
        return 0 if success else 1
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
        return 1
    except Exception:
        logger.exception("Production failed")
        return 1
    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    import sys
    sys.exit(main())