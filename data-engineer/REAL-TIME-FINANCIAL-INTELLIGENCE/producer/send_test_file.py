#!/usr/bin/env python3
"""
Send validated JSONL transaction records to an isolated Kafka topic.
Production topics are explicitly blocked.
"""

import argparse
import json
import logging
import sys
import time

from kafka import KafkaProducer

from producer.transaction_producer import validate_transaction


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("TestFileProducer")

ISOLATED_TOPIC_PREFIX = "transactions-iso-"


def send_file(file_path, topic, bootstrap, rate):
    """Validate and send records from a JSONL file."""

    if not isinstance(topic, str) or not topic.startswith(ISOLATED_TOPIC_PREFIX):
        raise ValueError(
            f"Topic must start with {ISOLATED_TOPIC_PREFIX!r}; "
            "production topics are not permitted"
        )

    if rate < 1:
        raise ValueError("Rate must be positive")

    if not bootstrap or not bootstrap.strip():
        raise ValueError("Bootstrap servers must not be empty")

    sent = 0
    failed = 0
    producer = None

    # Open the input before creating a Kafka client.
    with open(file_path, "r", encoding="utf-8") as file_handle:
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                value_serializer=lambda value: json.dumps(
                    value, separators=(",", ":")
                ).encode("utf-8"),
                acks="all",
                retries=3,
                compression_type="gzip",
                linger_ms=5,
                request_timeout_ms=30000,
            )

            interval = 1.0 / rate

            for line_number, line in enumerate(file_handle, start=1):
                line = line.strip()
                if not line:
                    continue

                try:
                    record = json.loads(line)

                    if not validate_transaction(record):
                        raise ValueError("Record failed transaction schema validation")

                    future = producer.send(topic, value=record)
                    future.get(timeout=10)
                    sent += 1

                except Exception as exc:
                    failed += 1
                    logger.error(
                        "Failed to process input line %d: %s",
                        line_number,
                        exc,
                    )

                # Rate-limit nonblank input records, including failed attempts.
                time.sleep(interval)

        finally:
            if producer is not None:
                try:
                    producer.flush(timeout=30)
                finally:
                    producer.close(timeout=10)

    logger.info("Complete: sent=%d, failed=%d", sent, failed)
    return sent, failed


def main():
    parser = argparse.ArgumentParser(
        description="Send validated JSONL records to an isolated Kafka topic"
    )
    parser.add_argument("--file", required=True, help="JSONL file path")
    parser.add_argument(
        "--topic",
        required=True,
        help="Isolated Kafka topic (must start with transactions-iso-)",
    )
    parser.add_argument(
        "--bootstrap",
        default="localhost:9092",
        help="Kafka bootstrap servers",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=100,
        help="Maximum processing rate in records per second",
    )

    args = parser.parse_args()

    if not args.topic.startswith(ISOLATED_TOPIC_PREFIX):
        parser.error("--topic must start with 'transactions-iso-'")

    if args.rate < 1:
        parser.error("--rate must be positive")

    if not args.bootstrap.strip():
        parser.error("--bootstrap must not be empty")

    try:
        _, failed = send_file(
            file_path=args.file,
            topic=args.topic,
            bootstrap=args.bootstrap,
            rate=args.rate,
        )
        return 1 if failed else 0

    except Exception:
        logger.exception("File production failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
