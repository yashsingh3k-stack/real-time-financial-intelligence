# Real-Time Financial Intelligence & Anomaly Investigation Platform

End-to-end financial transaction ingestion, streaming validation, medallion storage on HDFS, anomaly detection, monitoring, and Next.js analytics dashboard built around Apache Kafka, PySpark Structured Streaming, Hadoop HDFS, and Next.js.

- **Current verified unit/integration suite:** `263 passed` (`analytics: 48`, `monitoring: 18`, `producer: 80`, `streaming: 117`) in Python 3.11 / PySpark 3.5.6.
- **Audit & progress records:** [`AUDIT_REPORT.md`](AUDIT_REPORT.md), [`PROJECT_PROGRESS.md`](PROJECT_PROGRESS.md), [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md), and [`producer/DELIVERY_SEMANTICS.md`](producer/DELIVERY_SEMANTICS.md).
- **Container status (Phase 8):** Files-first Docker Compose scaffold is committed; live `docker compose build`/up, `promtool` validation, volume ownership, and Java 17 HDFS CLI checks remain pending Docker Desktop WSL integration.

## Repository Layout

The active project root lives at `data-engineer/REAL-TIME-FINANCIAL-INTELLIGENCE/` inside the outer Git repository:

| Path | Purpose |
|---|---|
| `schemas/transaction_schema.json` | Draft-07 JSON Schema contract for all 12 transaction fields |
| `producer/` | Synthetic generator, hardened Kafka producer (`transaction_producer.py`), file sender, delivery semantics doc, and 80 tests |
| `streaming/` | Hardened Spark Structured Streaming processor (`transaction_stream_hardened.py`), fail-closed wrapper (`run_hardened_stream.py` / `.sh`), and 117 tests (including `test_container_overrides.py`) |
| `analytics/` | Legacy/v3 anomaly detection, consolidated runner (`analytics/consolidated/runner.py`), pure-Python rules (`anomaly_rules.py`), output-safety helpers (`output_safety.py`), Hive/SQL DDL, dashboard exporter, and 48 tests |
| `monitoring/` | Stdlib metrics registry, JSON structured log formatter, alert evaluator, health checker, HTTP exporter (`metrics_server.py`), Prometheus/alert YAML templates, and 18 tests |
| `financial-intelligence/` | Next.js 16.4.2 / React 19.3.0 dashboard reading `data/dashboard.json` via `/api/analytics` |
| `compose.yaml`, `docker/`, `.env.example`, `.dockerignore` | Isolated Phase 8 Docker Compose stack and multi-stage Dockerfiles |
| `AUDIT_REPORT.md`, `PROJECT_PROGRESS.md` | Verification audit (including §§11–14 isolated live runs) and phase tracker |

> Note: A separate `financial-intelligence/` folder also exists at the outer repository root (`../../financial-intelligence/`) without `data/` or `package-lock.json`. The active dashboard wired to `analytics/export_dashboard_data.py` is `data-engineer/REAL-TIME-FINANCIAL-INTELLIGENCE/financial-intelligence/`.

## Prerequisites (Host-Native Workflow)

- Python 3.11 environment with `requirements-dev.txt` installed (`kafka-python==2.0.2`, `pyspark==3.5.6`, `pytest==9.2.0`; host env used in verification: `/home/yash/spark311env/bin/python`)
- Apache Kafka 3.7.2 (KRaft or ZooKeeper) and Hadoop HDFS 3.3.x
- Spark 3.5.6 Kafka connector JARs (`spark-sql-kafka-0-10_2.12-3.5.6.jar`, `spark-token-provider-kafka-0-10_2.12-3.5.6.jar`, `kafka-clients-3.4.1.jar`, `commons-pool2-2.11.1.jar`, `lz4-java-1.8.0.jar`, `slf4j-api-2.0.7.jar`)
- Node.js 22+ (or Bun 1.3.14) for `financial-intelligence/`

## Quickstart: Running Tests

```bash
cd data-engineer/REAL-TIME-FINANCIAL-INTELLIGENCE
/home/yash/spark311env/bin/python -m pytest -q
```

Expected result: `263 passed` across `analytics/` (48), `monitoring/` (18), `producer/` (80), and `streaming/` (117).

## Production Isolation Rules

To protect the audited `1,000,000`-record dataset and checkpoints, all test scripts and Compose defaults enforce strict isolation:

- **Never target production paths/topics for experiments:** Production uses topic `transactions-million` and HDFS base `hdfs://localhost:9000/financial-intelligence/million_run`.
- **Mandatory isolated topic prefix:** `producer/transaction_producer.py` and `streaming/run_hardened_stream.py` require topics starting with `transactions-iso-`.
- **Mandatory isolated HDFS namespace:** `streaming/run_hardened_stream.py` requires `TEST_HDFS_BASE` strictly under `/financial-intelligence/testing` and `TEST_CHECKPOINT` strictly under `TEST_HDFS_BASE`.
- **No auto-cleanup or overwrite:** Clean mode refuses to reuse an existing output base or checkpoint. On crash (e.g., mid-batch `SIGKILL`), leftover `.staging.` directories trigger fail-closed refusal—inspect and clean manually before replaying.

## Host-Native Pipeline Commands

### 1. Produce Synthetic Transactions to an Isolated Topic

```bash
python -m producer.transaction_producer \
  --topic transactions-iso-demo \
  --bootstrap localhost:9092 \
  --count 100 \
  --rate 1000 \
  --retries 3
```

Optional flag: `--output <path.jsonl>`. Delivery uses `acks=all`, `retries=3`, and `max_in_flight=1`; note that `kafka-python==2.0.2` rejects `enable_idempotence`, so the producer is **not** idempotent (see [`producer/DELIVERY_SEMANTICS.md`](producer/DELIVERY_SEMANTICS.md)).

### 2. Run the Hardened Streaming Wrapper

All three core env vars are required (no defaults):

```bash
export TEST_KAFKA_TOPIC="transactions-iso-demo"
export TEST_HDFS_BASE="hdfs://localhost:9000/financial-intelligence/testing/demo"
export TEST_CHECKPOINT="${TEST_HDFS_BASE}/checkpoints/transactions"
./streaming/run_hardened_stream.sh
```

Set `TEST_RESUME=1` only when intentionally resuming a previously validated checkpoint. Optional container/override env vars: `TEST_KAFKA_BOOTSTRAP`, `TEST_HDFS_NAMESPACE` (authority-only override; path stays locked to `/financial-intelligence/testing`), `TEST_KAFKA_LIST_VIA_PYTHON=1`, `KAFKA_TOPICS_SCRIPT`, and `HDFS_BIN` (used by `analytics/consolidated/output_safety.py`).

### 3. Analytics & Dashboard Export

- **Consolidated runner (`analytics/consolidated/runner.py`):** Supports `--no-write` (skip Parquet/JSON writes for validation runs) and `--validate-only` (input checks only).
- **Dashboard JSON export:** `analytics/export_dashboard_data.py` reads `silver/transactions/batch_id=0` and `analytics/anomalies_v3`, writing `financial-intelligence/data/dashboard.json`.
- **SQL DDL:** External table definitions (`silver_transactions`, `transaction_anomalies`) live in `analytics/create_analytics_tables.sql`; views live in `analytics/create_analytics_views.sql`.

### 4. Monitoring & Alerts (Opt-In)

When no `MONITORING_*` env var is set, `transaction_stream_hardened.py` skips monitoring hooks completely. Available variables:

- `MONITORING_ENABLED=1`
- `MONITORING_METRICS_DIR=<dir>` (or `MONITORING_PROM_PATH`, `MONITORING_JSON_PATH`)
- `MONITORING_METRICS_HOST` (default `127.0.0.1`) and `MONITORING_METRICS_PORT` (default `9108`)
- `MONITORING_JSON_LOGS=1`

Standalone HTTP server exposing `/metrics`, `/health`, and `/alerts`:

```bash
python -m monitoring.metrics_server \
  --host 127.0.0.1 \
  --port 9108 \
  --prom-file /path/to/metrics.prom \
  --metrics-json /path/to/metrics.json \
  --kafka localhost:9092
```

Pass `--checkpoint`, `--data-base`, `--skip-kafka`, `--disable-freshness`, or `--health-cache-seconds` as needed. Alert definitions live in `monitoring/alert_rules.yml` (group `financial_intelligence_streaming`) and host-side scrape config lives in `monitoring/prometheus.yml`.

### 5. Dashboard (Next.js)

```bash
cd financial-intelligence
npm ci
npm run build
npm run start
```

The UI (`src/app/page.tsx`) fetches `/api/analytics` (`src/app/api/analytics/route.ts`), which reads `data/dashboard.json` relative to `process.cwd()`.

## Docker Compose Stack (Phase 8 — Files-First)

> **Validation pending:** Docker Desktop WSL integration is currently disabled in the development WSL distro. `compose.yaml`, the Dockerfiles, and `docker/prometheus.compose.yml` passed offline indentation/structural checks and container-override unit tests, but live `docker compose build`/up, `promtool` checks, named-volume permissions (`kafka_data`, `namenode_data`, `datanode_data`), and Hadoop 3.3.6 client behavior under Java 17 have **not** been executed live yet.

Copy `.env.example` to `.env` (`.env` is gitignored) before running Compose. Host ports are shifted to avoid colliding with local services:

| Service | Profile | Container Port | Host Default (`.env.example`) |
|---|---|---|---|
| `kafka` (`apache/kafka:3.7.2`, KRaft) | default | `9092` (internal) / `19092` | `19092` |
| `kafka-init` | default | — | Creates `transactions-iso-docker-dev` (3 partitions, RF=1) |
| `namenode` (`apache/hadoop:3.3.6`) | default | `9000` / `9870` | `19000` (RPC) / `19870` (UI) |
| `datanode` (`apache/hadoop:3.3.6`) | default | — | — |
| `producer` | `tools` | — | Runs `transaction_producer` against `kafka:9092` |
| `stream-processor` | `streaming` | `9108` | Uses `TEST_HDFS_NAMESPACE`, `TEST_KAFKA_LIST_VIA_PYTHON=1`, `HDFS_BIN` |
| `metrics-server` | `monitoring` | `9108` | `9108` |
| `prometheus` (`prom/prometheus:latest`) | `monitoring` | `9090` | `9090` |
| `dashboard` (`node:22-slim`) | `dashboard` | `3000` | `3000` |

Once Docker Desktop WSL integration is enabled:

```bash
cp .env.example .env
docker compose config --quiet
docker run --rm \
  -v "$PWD/docker/prometheus.compose.yml:/etc/prometheus/prometheus.yml:ro" \
  -v "$PWD/monitoring/alert_rules.yml:/etc/prometheus/alert_rules.yml:ro" \
  --entrypoint promtool prom/prometheus:latest check config /etc/prometheus/prometheus.yml
docker compose --profile monitoring --profile dashboard --profile tools up -d --build
```

Note that `financial-intelligence/data/dashboard.json` is owned by UID/GID `1000:1000` (`-rw-------`), matching the `node` user in `node:22-slim`; relax with `chmod 644` if running under a different UID.
