# Architecture

Technical overview of the Real-Time Financial Intelligence & Anomaly Investigation Platform, aligned with verified code and audit records through commit `c2c379a` (Phase 9 docs added on top).

## High-Level Data Flow

```mermaid
flowchart LR
    P["transaction_producer.py\n(kafka-python 2.0.2)"] -->|"acks=all, retries=3\ntransactions-iso-* / transactions-million"| K["Apache Kafka 3.7.2\n(3 partitions, RF=1)"]
    K --> S["PySpark 3.5.6\ntransaction_stream_hardened.py"]
    S -->|"Raw + metadata"| B["HDFS Bronze"]
    S -->|"Valid events"| V["HDFS Silver"]
    S -->|"Invalid events + reason"| Q["HDFS Quarantine"]
    S -->|"Atomic rename + manifest"| C["HDFS Commits & Checkpoint"]
    S -.->|"Opt-in MONITORING_* hooks"| M["metrics_server.py\n/metrics /health /alerts"]
    M -.-> PR["Prometheus + alert_rules.yml"]
    V --> A["Analytics\nanomaly_detection.py (v3)\nconsolidated/runner.py"]
    A --> E["export_dashboard_data.py"]
    E --> D["financial-intelligence\nNext.js 16 /api/analytics"]
```

## 1. Ingestion & Delivery Semantics

- **Schema contract (`schemas/transaction_schema.json`):** Draft-07 JSON Schema with `additionalProperties: false` and 12 required fields:
  - Identifiers: `event_id` (UUID v4), `transaction_id` (`^txn-\d{9}$`), `customer_id` (`^cust-\d{5}$`, `cust-00001`–`cust-20000`), `device_id` (`^device-\d{5}$`, `device-00001`–`device-10000`)
  - Timestamps: `event_time`, `ingested_at` (ISO 8601 UTC)
  - Amount & enums: `amount` (`100`–`50000`), `currency` (`INR`), `merchant_category` (`groceries`, `electronics`, `fuel`, `travel`, `restaurants`), `city` (`Bengaluru`, `Mumbai`, `Delhi`, `Pune`, `Hyderabad`), `channel` (`mobile`, `web`, `pos`), `transaction_type` (`purchase`, `refund`)
- **Producer (`producer/transaction_producer.py`):** Defaults to `--count 100`, `--rate 1000`, `--retries 3`, `--bootstrap localhost:9092`, with required `--topic` (`transactions-iso-*`). Uses `acks=all`, `retries=3`, `max_in_flight=1`, and `request_timeout_ms=30000`. Because `kafka-python==2.0.2` rejects `enable_idempotence`, the producer is **not** idempotent; full limitations are documented in [`../producer/DELIVERY_SEMANTICS.md`](../producer/DELIVERY_SEMANTICS.md).

## 2. Streaming Processing & Storage-Layer Idempotency

`streaming/transaction_stream_hardened.py` consumes Kafka with Spark 3.5.6 Structured Streaming (requires the 6 pinned Kafka connector JARs listed in `README.md`), parses/validates records against the externalized schema, and splits each micro-batch into three HDFS layers under `<HDFS_BASE>`:

- `bronze/transactions` — raw Kafka records plus processing metadata
- `silver/transactions` — schema-valid, range-checked records
- `quarantine/transactions` — invalid records with rejection reasons

### Reliability & Fail-Closed Guarantees

The streaming query itself is **not** claimed to be end-to-end idempotent; durability and replay safety are enforced at the storage layer using helpers shared from `analytics/consolidated/output_safety.py`:

1. Each batch writes to unique sibling `.staging.<run_id>` directories (never overwriting target partitions).
2. Layers are published only after verification, followed by a commit manifest under `<HDFS_BASE>/commits/batch_id=<n>`.
3. On restart (`TEST_RESUME=1`), already-committed batches are skipped; leftover `.staging.` directories or malformed checkpoints cause fail-closed refusal (verified live via isolated `SIGTERM` checkpoint recovery in `AUDIT_REPORT.md` §13 and mid-batch `SIGKILL` drill in §14).

### Safety Wrapper & Container Overrides

`streaming/run_hardened_stream.py` wraps `transaction_stream_hardened.py` with fail-closed validation before starting Spark:

| Variable | Requirement / Behavior |
|---|---|
| `TEST_KAFKA_TOPIC` | Required; rejects `transactions-million` and known existing topics; requires prefix `transactions-iso-` and broker presence |
| `TEST_HDFS_BASE` | Required; rejects `/financial-intelligence/million_run` on any authority; must be a strict descendant of the test namespace |
| `TEST_CHECKPOINT` | Required; must be a strict descendant of `TEST_HDFS_BASE` |
| `TEST_RESUME` | Optional; unset/empty for clean mode (refuses existing base/checkpoint), `"1"` for validated resume mode |
| `TEST_HDFS_NAMESPACE` | Optional opt-in override; allows changing only `hdfs://<host>:<port>` while keeping path locked to `/financial-intelligence/testing` (no query/fragment/params, explicit port required) |
| `TEST_KAFKA_LIST_VIA_PYTHON` | Optional (`1`/`true`/`yes`); uses `KafkaAdminClient.list_topics()` (`kafka-python`) instead of shelling out to `kafka-topics.sh`, closing the client in `finally` |
| `KAFKA_TOPICS_SCRIPT` | Optional CLI path override when `TEST_KAFKA_LIST_VIA_PYTHON` is off (defaults to host `/home/yash/kafka_2.13-3.7.2/bin/kafka-topics.sh`) |
| `HDFS_BIN` | Read by `analytics/consolidated/output_safety.py` (defaults to `/usr/local/hadoop/bin/hdfs`; set to `/opt/hadoop/bin/hdfs` in `docker/Dockerfile.spark`) |

## 3. Audited Production Baseline & Anomaly Grain

Audited HDFS production counts (see [`../AUDIT_REPORT.md`](../AUDIT_REPORT.md)):

- **Bronze:** `1,000,004` records (5 batches)
- **Silver:** `1,000,003` records (5 batches; `batch_id=0` holds `1,000,000` records, ₹25,075,983,593.78, 0 dupes)
- **Quarantine:** `1` record (in `batch_id=3`)
- **HDFS health note:** 89 reported under-replicated blocks were traced to `/tmp/yarn` staging with default replication=10 on a single DataNode; project data (replication=1) has 0 corrupt and 0 missing blocks.

### Anomaly Detection Rules

| Rule | Threshold | Production `anomalies_v3` (Dashboard) | Consolidated Runner |
|---|---|---|---|
| `HIGH_VALUE_TRANSACTION` | `amount >= 45000` | `100,850` | `100,850` |
| `HIGH_CUSTOMER_ACTIVITY` | `>= 68` transactions per customer | `181` (**customer grain**) | `12,658` (**transaction grain**) |
| `CUSTOMER_RELATIVE_HIGH_AMOUNT` | `>= 20` history, `amount > mean + 2 * stddev` | `1,260` | `1,260` |

Both counts for `HIGH_CUSTOMER_ACTIVITY` are exact reconciliations of the same 1M-record Silver dataset (`batch_id=0`): 181 distinct customers generate 12,658 total transactions. Consolidated runner total flagged rows = `114,768`.

## 4. Monitoring & Alerting (Phase 7)

Implemented in `monitoring/` (18 unit tests, zero external runtime dependencies beyond Python stdlib) with opt-in best-effort hooks in `streaming/transaction_stream_hardened.py`:

- **Activation env vars:** `MONITORING_ENABLED`, `MONITORING_METRICS_DIR`, `MONITORING_PROM_PATH`, `MONITORING_JSON_PATH`, `MONITORING_METRICS_HOST` (default `127.0.0.1`), `MONITORING_METRICS_PORT`, `MONITORING_JSON_LOGS`.
- **Exporter (`monitoring/metrics_server.py`):** Serves `/metrics` (Prometheus 0.0.4; emits `fi_metrics_file_present 0` safely on cold start before `.prom` exists), `/health` (cached check of Kafka reachability, checkpoint/staging if configured, and freshness thresholds), and `/alerts`.
- **Key metrics (`monitoring/metrics.py`):** `fi_stream_up`, `fi_batches_committed_total`, `fi_batches_skipped_total`, `fi_last_skipped_batch_id`, `fi_records_total` (`layer`), `fi_last_batch_records` (`layer`), `fi_last_batch_id`, `fi_last_commit_timestamp_seconds`, `fi_last_batch_duration_seconds`, `fi_last_quarantine_ratio`, `fi_batch_duration_seconds`, `fi_stream_errors_total`, and Kafka rate/row metrics (`fi_kafka_input_rows_per_second`, `fi_kafka_processed_rows_per_second`, `fi_kafka_last_input_rows`). See `monitoring/metrics.py` for the full registry definition.
- **Alert rules (`monitoring/alert_rules.yml`, group `financial_intelligence_streaming`):**

| Alert | Expression | For | Severity |
|---|---|---|---|
| `FiStreamDown` | `fi_stream_up == 0` | `1m` | critical |
| `FiQuarantineRateWarning` | `fi_last_quarantine_ratio >= 0.05 and fi_last_quarantine_ratio < 0.20` | `2m` | warning |
| `FiQuarantineRateCritical` | `fi_last_quarantine_ratio >= 0.20` | `1m` | critical |
| `FiCommitStaleWarning` | `(time() - fi_last_commit_timestamp_seconds) >= 300 and < 900` | `1m` | warning |
| `FiCommitStaleCritical` | `(time() - fi_last_commit_timestamp_seconds) >= 900` | `1m` | critical |
| `FiBatchDurationHigh` | `fi_last_batch_duration_seconds >= 300` | `1m` | critical |
| `FiStreamErrorsDetected` | `increase(fi_stream_errors_total[5m]) >= 1` | — | critical |

## 5. Dashboard Serving

- `analytics/export_dashboard_data.py` aggregates `silver/transactions/batch_id=0` and `analytics/anomalies_v3` into `financial-intelligence/data/dashboard.json`.
- `financial-intelligence/src/app/api/analytics/route.ts` reads `join(process.cwd(), "data", "dashboard.json")` and returns HTTP `503` if missing.
- `financial-intelligence/src/app/page.tsx` fetches `/api/analytics` to render KPIs, transaction mix, geography, channels, and anomaly detection panels.

## 6. Docker Compose Topology (Phase 8 — Files-First)

All services attach to an isolated bridge network (`fi-net`) with dedicated named volumes (`kafka_data`, `namenode_data`, `datanode_data`, `metrics_data`, `prometheus_data`) so Compose never touches host Kafka/HDFS directories or `million_run`.

- `kafka` (`apache/kafka:3.7.2`, KRaft, `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) uses dual listeners (`PLAINTEXT://kafka:9092` internal, `PLAINTEXT_HOST://localhost:19092` host).
- `kafka-init` creates `transactions-iso-docker-dev` (3 partitions, RF=1) once `kafka` is healthy.
- `namenode` and `datanode` (`apache/hadoop:3.3.6`, replication=1, permissions disabled for local dev) expose RPC on host `19000` and Web UI on `19870`.
- `docker/Dockerfile.spark` builds on `python:3.11-slim-bookworm` with `openjdk-17-jre-headless`, the 6 pinned Spark 3.5.6 Kafka JARs, and `/opt/hadoop` copied from `apache/hadoop:3.3.6` (`HADOOP_LOG_DIR=/tmp/hadoop-logs` for non-root `appuser`).
- `docker/prometheus.compose.yml` scrapes `metrics-server:9108` and mounts `monitoring/alert_rules.yml` read-only without modifying host-oriented `monitoring/prometheus.yml`.

### Pending Live Verification Items

1. Enable Docker Desktop WSL integration and run `docker compose config --quiet` + `promtool check config` on `monitoring/prometheus.yml`, `monitoring/alert_rules.yml`, and `docker/prometheus.compose.yml`.
2. Build and boot all Compose profiles, checking first-boot non-root volume ownership on `kafka_data`, `namenode_data`, and `datanode_data`.
3. Verify `hdfs dfs -ls hdfs://namenode:9000/` inside `stream-processor` (Hadoop 3.3.6 client under Java 17; add `HADOOP_CLIENT_OPTS` `--add-opens` flags only if needed).
4. Execute Phase 10 final E2E stream validation (isolated Compose run and/or separately scoped manual `.staging.` replay).
