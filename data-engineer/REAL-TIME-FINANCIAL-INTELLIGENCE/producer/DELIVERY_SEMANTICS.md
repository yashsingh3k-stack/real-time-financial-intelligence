# Kafka Producer Delivery Semantics

This document describes the delivery outcomes, retry behavior, and operational semantics of the `TransactionProducer` in `producer/transaction_producer.py`.

---

## 1. Delivery Outcomes

Each record sent through `_send_with_retry()` results in exactly one of three outcomes:

| Outcome | Condition | Description |
|---------|-----------|-------------|
| **confirmed** | `future.get(timeout=10)` returns successfully | Broker acknowledged the record with `acks="all"`. The record was accepted by the leader and the configured in-sync replicas at the time of acknowledgement. |
| **failed** | Validation fails, or all safe application retry attempts exhausted | The record was definitively not sent to the broker. Validation failures are immediate; send exhaustion occurs after `max_retries + 1` attempts of `KafkaTimeoutError` from `send()`. |
| **uncertain** | Direct non-retryable `KafkaError` from `send()`, unexpected exception from `send()`, or any exception from `future.get()` | The outcome cannot be established. The broker may have committed the record, or it may have failed. Application **never retries** uncertain outcomes. |

The producer classifies outcomes as `confirmed`, `failed`, or `uncertain`. **No at-least-once or exactly-once delivery guarantee is provided.** Uncertain outcomes require external reconciliation.

### Outcome Flow

```
produce()
  ├─ validate_transaction() → False → failed
  └─ _send_with_retry()
       ├─ send() raises KafkaTimeoutError → retry (up to max_retries+1)
       │    ├─ eventually succeeds → future.get() → confirmed
       │    ├─ future.get() raises → uncertain
       │    └─ all retries exhausted → failed
       ├─ send() raises other KafkaError → uncertain
       ├─ send() raises Exception → uncertain
       └─ future.get() raises (any) → uncertain
```

---

## 2. Retry Behavior

### Application-Level Retries

- **Only** `KafkaTimeoutError` raised **directly by `producer.send()`** is retried.
- Maximum attempts = `max_retries + 1` (default: 4 attempts).
- Backoff between attempts = `retry_backoff_ms` (default: 1000 ms).
- No application-level retry after `future.get()` errors — outcome is **uncertain**.
- Other direct exceptions from `send()`, including unexpected generic exceptions, produce an `uncertain` result. They do not trigger application-level resend.

### Kafka Internal Retries (Distinct)

- Configured via `KafkaProducer(retries=max_retries)`.
- Handles broker-side transient errors that the client classifies as retriable (e.g., leader election, replica sync, network partitions).
- Operates **inside** the Kafka client's sender thread, before the future completes.
- Whether a broker error is retried depends on the error's retriable classification within the Kafka client and the configured retry limit. Not every broker error is retried.
- Application retries and internal retries operate at different layers:
  - **Application**: direct `send()` exceptions classified as `KafkaTimeoutError` only.
  - **Internal**: broker response errors converted to failed futures, subject to client's retry policy.

### Retry Boundaries

| Error Type | Source | Application Retry? | Internal Retry? |
|------------|--------|-------------------|-----------------|
| `KafkaTimeoutError` on `send()` | Direct send() exception | ✅ Yes (max_retries+1) | N/A |
| `LeaderNotAvailableError` on `future.get()` | Broker response | ❌ No (uncertain) | Subject to client retry policy |
| `NotEnoughReplicasError` on `future.get()` | Broker response | ❌ No (uncertain) | Subject to client retry policy |
| `UnknownTopicOrPartitionError` on `future.get()` | Broker response | ❌ No (uncertain) | Subject to client retry policy |
| `KafkaTimeoutError` on `future.get()` | Ack timeout | ❌ No (uncertain) | Subject to client retry policy |
| Unexpected `KafkaError` on `send()` | Direct raise | ❌ No (uncertain) | N/A |
| Generic `Exception` on `send()` | Serialization, etc. | ❌ No (uncertain) | N/A |

---

## 3. Kafka Configuration

| Setting | Value | Rationale |
|---------|-------|-----------|
| `acks` | `"all"` | Wait for acknowledgements from all in-sync replicas according to Kafka's `acks=all` policy. Effective durability also depends on broker configuration, replication factor, `min.insync.replicas`, and the failure scenario. This does not guarantee disk-level persistence or unconditional durability on every ISR replica. |
| `retries` | `max_retries` (default: 3) | Kafka internal sender retries for broker-side errors classified as retriable by the client. |
| `retry_backoff_ms` | `retry_backoff_ms` (default: 1000) | Backoff between internal retries. |
| `max_in_flight_requests_per_connection` | `1` | Helps preserve ordering when retries occur. Does not provide deduplication or exactly-once delivery. |
| `compression_type` | `"gzip"` | Reduces network bandwidth. |
| `linger_ms` | `5` | Small batching window for throughput. |
| `batch_size` | `16384` | Batch records up to 16 KB. |
| `buffer_memory` | `33554432` (32 MB) | Total memory for unsent records. |
| `request_timeout_ms` | `30000` | Overall request timeout. |
| `enable_idempotence` | **Not set** | **Unsupported in kafka-python 2.0.2**; would raise `TypeError`. |

---

## 4. Delivery Guarantees — Explicit Limitations

### No Exactly-Once Delivery

This producer **does not guarantee exactly-once delivery**. The `enable_idempotence` feature required for exactly-once semantics is not available in kafka-python 2.0.2. Producer idempotence alone does not provide end-to-end exactly-once semantics.

### Possible Duplicates

Duplicates **can occur** in the following scenarios:

1. **Ack timeout after broker commit**: `send()` succeeds, broker commits, but ack is lost. `future.get()` times out → `"uncertain"`. Application does not retry. If the record was committed, it exists in Kafka but is not in the output file. Downstream may process it.

2. **Unexpected exception on `send()`**: If `send()` raises an unanticipated `KafkaError` or generic `Exception`, the outcome is `"uncertain"`. The record may have been enqueued. No retry is attempted.

3. **Crash after `send()` but before `future.get()`**: If the process crashes after the record is accepted by the Kafka client but before acknowledgement, the record may be in-flight.

4. **Kafka client retries or application-level replay**: Depending on acknowledgement and failure timing, duplicates may arise from Kafka client internal retries or from application-level replay of an uncertain outcome.

5. **Application-level replay after uncertain outcome**: If an external process re-sends a record that was previously classified as `uncertain`, and the original record was already accepted by Kafka, a duplicate is created.

### Not Guaranteed At-Least-Once

The producer does not guarantee at-least-once delivery. The following can cause **data loss**:

1. **Validation failures**: Invalid records are dropped immediately (`"failed"`).
2. **Send exhaustion**: After `max_retries+1` `KafkaTimeoutError` on `send()`, the record is `"failed"` and not sent.
3. **Process crash before flush**: Records remaining only in producer memory and not accepted by Kafka may be lost when the process exits. The producer's in-memory state is lost when its process exits; Kafka does not automatically republish records that were only in the producer's memory. Not every record not yet acknowledged is necessarily lost — some may have been accepted by Kafka but not yet acknowledged.
4. **Output file divergence**: The JSONL file is not atomically written with Kafka acknowledgement.

---

## 5. JSONL Output File

### Behavior

- **Exclusive creation**: `open("x", encoding="utf-8")` — fails if file exists (prevents accidental truncation).
- **Only confirmed records**: Written to file **after** `future.get()` returns successfully.
- **Uncertain/failed records**: Excluded from output file entirely.
- **Write and flush**: Each confirmed record is written with `file_handle.write()`. The file is flushed once at normal completion (`file_handle.flush()`). Per-record flushing or `fsync` is not performed.

### File vs. Kafka Divergence

The file is **not atomically coupled** with Kafka acknowledgement. The JSONL file and Kafka acknowledgement are not an atomic transaction.

| Scenario | Kafka | JSONL File |
|----------|-------|------------|
| Normal completion | All confirmed | All confirmed (written when corresponding file writes succeed) |
| Crash after `send()` but before `future.get()` | Uncertain (may be committed) | Not written |
| Crash after `future.get()` but before `write()` | Confirmed | Not written |
| Write failure (disk full) | Confirmed | Incomplete/missing |
| Process kill after flush but before close | Confirmed | Written (flushed at normal completion) |

**Implication**: The JSONL file is a **best-effort snapshot** of confirmed records. A file-write failure or process crash can leave Kafka and the JSONL file inconsistent. It should not be treated as the authoritative source of truth. Consumers should read from Kafka directly.

---

## 6. Shutdown and Cleanup

### Normal Completion (`produce()` returns)

1. Flush Kafka producer: `producer.flush(timeout=30)` — waits for outstanding sends to complete, subject to the timeout. Flush completion does not imply every record was successfully acknowledged; individual delivery outcomes are tracked separately.
2. Flush file handle: `file_handle.flush()`.
3. Close file handle: `file_handle.close()`.
4. Return `success` boolean.
5. `main()` `finally` block calls `producer.close()` → `kafka_producer.close(timeout=10)`.

### Exception / Interrupt (`BaseException` caught in `produce()`)

1. Attempt cleanup flush: `producer.flush(timeout=10)` if production started.
2. Re-raise original exception (preserves `KeyboardInterrupt`, `RuntimeError`, etc.).
3. `finally` block closes file handle (errors logged, not raised).
4. `main()` `finally` block calls `producer.close()`.

### `close()` Method

- **Idempotent**: Safe to call multiple times.
- **Detaches first**: `self.producer = None` before attempting close.
- **No flush**: Flush is owned by `produce()`; `close()` only calls `kafka_producer.close(timeout=10)`.
- **Swallows errors**: Logs exceptions, does not re-raise (avoids masking original production exception from `main()`). Closure is not guaranteed if the underlying `close()` operation raises; the error is logged and the reference remains detached.
- **Supports standalone use**: Can be called without `produce()` to clean up the Kafka producer.

### Cleanup Behavior

| Scenario | File Close Attempted? | Kafka Producer Close Attempted? | Original Exception Preserved? |
|----------|----------------------|--------------------------------|-------------------------------|
| Normal success | ✅ | ✅ (via `main()`) | N/A |
| Production exception | ✅ | ✅ (via `main()`) | ✅ |
| KeyboardInterrupt | ✅ | ✅ (via `main()`) | ✅ |
| File close failure | ✅ (error logged) | ✅ | ✅ |
| Kafka close failure | ✅ | ✅ (error logged) | ✅ |

---

## 7. Statistics and Observability

The `stats` dictionary tracks three mutually exclusive counters per production run:

```python
stats = {
    "sent": int,      # confirmed deliveries
    "failed": int,    # validation failures + send exhaustion
    "uncertain": int, # all other error outcomes
    "errors": list    # human-readable error messages (first 10 logged)
}
```

- `produce()` returns `True` only if `sent == count` and `failed == 0` and `uncertain == 0`.
- Exit codes: `0` = all confirmed; `1` = any failure/uncertainty or exception.

---

## 8. Operational Recommendations

1. **Use isolated topics**: `--topic` must start with `transactions-iso-` to prevent production topic writes.
2. **Monitor `uncertain` rate**: High uncertain rate indicates broker/network issues requiring investigation.
3. **Set appropriate `max_retries`**: Higher values increase latency but reduce `failed` on transient buffer pressure.
4. **Do not rely on JSONL file for reconciliation**: Use Kafka consumer with offset management.
5. **Kafka ordering is per partition**: Consumers must handle ordering within a partition. Cross-partition ordering is not guaranteed.
6. **Completeness depends on consumer offset management, error handling, and downstream processing**: Idempotent downstream processing alone does not guarantee end-to-end exactly-once semantics. Coordinated transactional processing or equivalent sink guarantees are required.
7. **Test with `transactions-iso-` topics only**: Never point at production topics.

---

## 9. Version Compatibility and Limitations

| Component | Version | Notes |
|-----------|---------|-------|
| kafka-python | 2.0.2 | `enable_idempotence` unsupported; broker response errors → failed futures |
| Python | 3.11+ | Tested with 3.11.11 |

### Constructor Limitation

The `TransactionProducer` constructor installs signal handlers (`SIGINT`, `SIGTERM`). This is appropriate for CLI use but may conflict with embedding in a larger process that manages its own signal handling.

---

*Generated from `producer/transaction_producer.py` implementation.*