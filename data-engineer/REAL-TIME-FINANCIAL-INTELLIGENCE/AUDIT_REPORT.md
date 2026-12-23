# AUDIT REPORT — Real-Time Financial Intelligence & Anomaly Investigation Platform

**Date:** 2026-11-03
**Mode:** Autonomous overnight execution
**Auditor:** Senior Data Engineer (autonomous)

---

## EXECUTIVE SUMMARY

✅ **All critical data integrity checks PASSED.**
- Source dataset: 1,000,000 valid JSONL records, 0 duplicates, 0 nulls
- HDFS Bronze: 1,000,004 records (5 batches)
- HDFS Silver: 1,000,003 records (5 batches)
- HDFS Quarantine: 1 record (1 invalid in batch_id=3)
- Checkpoint: 5 batches committed, offsets intact
- Analytics: All reconciled to 1M transactions, ₹25,075,983,593.78
- HDFS: HEALTHY, 0 corrupt blocks, 0 missing blocks

---

## 1. SOURCE DATASET VERIFICATION

**File:** `data/samples/transactions_1000000.jsonl`

| Metric | Result | Expected | Status |
|--------|--------|----------|--------|
| Record count | 1,000,000 | 1,000,000 | ✅ PASS |
| Invalid JSON | 0 | 0 | ✅ PASS |
| Duplicate `event_id` | 0 | 0 | ✅ PASS |
| Duplicate `transaction_id` | 0 | 0 | ✅ PASS |
| Null/empty fields | 0 across all 12 fields | 0 | ✅ PASS |
| Amount range | 100.11 – 49,999.98 | 100 – 50,000 | ✅ PASS |
| Currency | INR only | INR | ✅ PASS |
| Transaction types | purchase, refund | purchase, refund | ✅ PASS |
| City distribution | Matches historical | Matches | ✅ PASS |
| Total amount | ₹25,075,983,593.78 | ₹25,075,983,593.78 | ✅ PASS |

---

## 2. HDFS LAYER AUDIT

### 2.1 Bronze Layer
**Path:** `/financial-intelligence/million_run/bronze/transactions/`

| Batch | Records | Size | _SUCCESS |
|-------|---------|------|----------|
| 0 | 1,000,000 | ~109 MB | ✅ |
| 1 | 1 | 3.3 KB | ✅ |
| 2 | 1 | 3.3 KB | ✅ |
| 3 | 1 | 2.6 KB | ✅ |
| 4 | 1 | 3.3 KB | ✅ |
| **Total** | **1,000,004** | | |

**Note:** Batch 0 contains the million-record run. Batches 1-4 are from subsequent test runs (1 record each).

### 2.2 Silver Layer
**Path:** `/financial-intelligence/million_run/silver/transactions/`

| Batch | Records | Size | _SUCCESS |
|-------|---------|------|----------|
| 0 | 1,000,000 | ~176 MB | ✅ |
| 1 | 1 | 6.9 KB | ✅ |
| 2 | 1 | 6.8 KB | ✅ |
| 3 | 0 | 1.8 KB | ✅ |
| 4 | 1 | 6.8 KB | ✅ |
| **Total** | **1,000,003** | | |

**Quality check (batch_id=0):**
- Null fields: 0 across all 17 columns
- Duplicate `event_id`: 0
- Duplicate `transaction_id`: 0
- Total amount: ₹25,075,983,593.78
- City distribution: Exact match to source
- Transaction types: 800,296 purchase / 199,704 refund

### 2.3 Quarantine Layer
**Path:** `/financial-intelligence/million_run/quarantine/transactions/`

| Batch | Records | Notes |
|-------|---------|-------|
| 0 | 0 | Million run: all valid |
| 1 | 0 | |
| 2 | 0 | |
| 3 | 1 | Contains 1 invalid record |
| 4 | 0 | |
| **Total** | **1** | |

---

## 3. CHECKPOINT INTEGRITY

**Path:** `/financial-intelligence/million_run/checkpoints/transactions/`

| Component | Status | Details |
|-----------|--------|---------|
| Metadata | ✅ | `{"id":"d8bb6610-9825-4498-90e9-a0cef1e89826"}` |
| Commits (0-4) | ✅ | All present, `nextBatchWatermarkMs: 0` |
| Offsets (0-4) | ✅ | Partition offsets tracked per batch |
| Sources | ✅ | Kafka source metadata present |
| Batch watermarks | ✅ | All 0 (batch timestamp consistent) |
| Offset progression | ✅ | Partition 0: 333324→333327, Partition 1: 333339→333340, Partition 2: 333337 |

**Checkpoint preservation: CONFIRMED**

---

## 4. ANALYTICS RECONCILIATION

All downstream analytics match the source truth:

| Report | Total Records | Total Amount | Status |
|--------|---------------|--------------|--------|
| City summary (Hive) | 1,000,000 | ₹25,075,983,593.78 | ✅ |
| Transaction type summary | 1,000,000 | ₹25,075,983,593.78 | ✅ |
| Merchant category summary | 1,000,000 | ₹25,075,983,593.78 | ✅ |
| Daily transaction trend | 1,000,000 | ₹25,075,983,593.78 | ✅ |
| City × Type summary | 1,000,000 | — | ✅ |
| Dashboard JSON | 1,000,000 | ₹25,075,983,593.78 | ✅ |
| Customer metrics | 20,000 customers | — | ✅ |

**All analytics reconciled: CONFIRMED**

---

## 5. HDFS HEALTH & UNDER-REPLICATED BLOCKS

### 5.1 Cluster Status
```
Configured Capacity: 1006.85 GB
Present Capacity:    939.14 GB
DFS Remaining:       938.50 GB
DFS Used:            661 MB (0.07%)
Live DataNodes:      1
Total Blocks:        550
```

### 5.2 Under-Replicated Blocks Analysis

**Finding:** 89 under-replicated blocks (reported by `dfsadmin -report` and `fsck /`)

**Root Cause:** ALL 89 blocks are in `/tmp/hadoop-yarn/staging/yash/.staging/job_1790615540612_0002/`

**Evidence:**
```
Target Replicas is 10 but found 1 live replica(s)
```

**Explanation:**
- These are YARN job staging files (jars, job.split, libjars)
- Created by a previous Spark/YARN job submission
- Target replication = 10 (YARN default for staging)
- Only 1 DataNode exists in this single-node cluster
- **This is EXPECTED behavior for a single-node cluster**
- NOT related to project data (Bronze/Silver/Quarantine use replication=1)

### 5.3 Filesystem Check (fsck)
```
Status: HEALTHY
Corrupt blocks: 0
Missing blocks: 0
Missing replicas: 801 (all in YARN staging, target=10)
Blocks queued for replication: 0
```

**Conclusion:** HDFS is HEALTHY. Under-replication is a configuration artifact of running YARN on a single DataNode with default replication=10. Project data (replication=1) is fully healthy.

---

## 6. DATA PRESERVATION STATUS

| Asset | Status | Verification |
|-------|--------|--------------|
| Spark checkpoint | PRESERVED | `/checkpoints/transactions/` intact, 5 batches |
| HDFS backup | PRESERVED | `/home/yash/hadoop_data_backup/` (706M, diff-verified) |
| Million-record dataset | PRESERVED | `data/samples/transactions_1000000.jsonl` (1M, verified) |
| Bronze layer | PRESERVED | 1,000,004 records |
| Silver layer | PRESERVED | 1,000,003 records |
| Quarantine layer | PRESERVED | 1 record |

---

## 7. EXPERIMENTAL FILES AND REVIEW STATUS

The repository contains scripts requiring review before staging or execution.

| File | Review status |
|------|---------------|
| `producer/transaction_producer.py` | Defaults `--count` to 100 and requires an isolated `--topic` (`transactions-iso-*`). |
| `producer/send_test_file.py` | Hardened: enforces `transactions-iso-*` prefix, `--rate` limiting, `validate_transaction()`, and safe `flush`/`close` (7 unit tests + verified live on 2026-12-23, see §14). |
| `streaming/transaction_stream_hardened.py` | Hardened implementation reviewed with regression tests. |
| `streaming/run_hardened_stream.py` | Live execution requires explicit isolated test settings. |
| `streaming/test_stream_hardened.py` | Streaming regression tests. |
| `streaming/test_transaction_stream_batch.py` | Batch-processing tests. |
| `streaming/transaction_e2e_test.py` | Uses paths under `million_run`; review before execution. |
| `streaming/transaction_invalid_test.py` | Uses paths under `million_run`; review before execution. |
| `streaming/transaction_stream_diagnostic.py` | Targets production Kafka/HDFS paths; do not execute in its current form. |
| `streaming/transaction_stream_live_test.py` | Uses overwrite writes; review output paths before execution. |
| `streaming/run_hardened_stream.sh` | Requires explicit test env vars; entrypoint fixed to `run_hardened_stream.py` (`9f15089`) and verified live on 2026-12-23 (see §14). |
| `analytics/consolidated/` | Consolidated analytics implementation and regression tests. |

Preserve local backups and pre-change snapshots unless cleanup is explicitly approved.
Do not execute experimental scripts against production topics, HDFS paths, or checkpoints.

---

## 8. REMAINING KNOWN ISSUES

| Issue | Severity | Status |
|-------|----------|--------|
| YARN staging under-replication | LOW | Expected in single-node environment; not project data |
| Multiple streaming script variants | MEDIUM | Require consolidation and safety review |
| Producer test utility safety | LOW | RESOLVED — `send_test_file.py` enforces `transactions-iso-*` prefix, positive `--rate`, `validate_transaction()`, and safe `flush`/`close`; covered by 7 unit tests and live smoke-tested on 2026-12-23 (see §14) |
| Producer unit-test coverage | LOW | 80 tests passed across `producer/test_transaction_producer_delivery.py` (35), `producer/test_transaction_producer_validation.py` (38), and `producer/test_send_test_file.py` (7) |
| Automated unit/regression tests | LOW | 222 tests passed in latest verified run (analytics 48, streaming 94, producer 80) against real PySpark 3.5.6; live integration remains separate |
| Live integration and end-to-end validation | LOW-MEDIUM | Isolated 2-batch checkpoint recovery & idle restart (§13), `send_test_file.py` + `run_hardened_stream.sh` smoke test, and mid-batch `SIGKILL` fail-closed drill (§14) verified on 2026-12-23; manual replay & production-scale E2E remain separate |
| Spark checkpoint recoverability | MEDIUM | PARTIALLY VERIFIED (2026-12-23) — isolated graceful `SIGTERM` recovery (§13), mid-batch `SIGKILL` fail-closed refusal on leftover `.staging.` dirs (§14), and read-only prod checkpoint metadata/offset/commit consistency (`0`–`4`, §14) verified. Manual `.staging.` cleanup/replay and live Spark recovery of the production checkpoint remain unverified. |
| Automatic cleanup of partial publication | REJECTED | Implementation violated safety constraints. Fail-closed behavior restored. Manual intervention required for partial publications. |

Resolved documentation issues:
- `requirements.txt` now lists core Python dependencies.
- `requirements-dev.txt` lists development test dependencies.
- `schemas/transaction_schema.json` now contains the transaction JSON Schema.

---


### 8.1 Spark Structured Streaming checkpoint recoverability

**Finding: PARTIALLY ADDRESSED — structural validation, isolated graceful-restart (`SIGTERM`) recovery, mid-batch `SIGKILL` fail-closed refusal, and read-only production checkpoint consistency verified; manual replay, mid-rename partial publication, and live production checkpoint recovery remain unverified.**

The resume preflight in `streaming/run_hardened_stream.py` calls `_validate_checkpoint_structure()` after confirming that the checkpoint path exists. The structural validator checks that:
- The checkpoint root is a directory.
- `metadata` exists, is readable, contains valid JSON representing an object, and has a non-empty string `id`.
- Both `offsets/` and `commits/` exist and contain at least one canonical numeric regular-file entry.
- Numeric log entries are regular files, not directories or symlinks.

**Unit-test evidence:**
- `_validate_resume()` invokes `_validate_checkpoint_structure(checkpoint)` before validating output commit markers.
- `TestValidateCheckpointStructure` covers valid structure and negative cases for missing, empty, malformed, or incorrectly typed metadata and log entries (**21 tests** passed).
- `py_compile` and `git diff --check` passed for the reviewed change.

**Live isolated integration evidence (2026-12-23 — see §13):**
- Executed against isolated topic `transactions-iso-ckpt-20261223-154514` (3 partitions) and HDFS base `hdfs://localhost:9000/financial-intelligence/testing/ckpt-recovery-20261223-154514`.
- **Run 0 (clean start, `TEST_RESUME` unset):** committed `batch_id=0` (`offsets/0` = `{"0": 6, "1": 3, "2": 3}`, bronze=12, silver=10, quarantine=2), then stopped via `SIGTERM` (exit 143).
- **Run 1 (`TEST_RESUME=1`, same checkpoint):** `_validate_resume()` passed (`batch_ids=[0]`), resumed from `offsets/0`, committed `batch_id=1` (`offsets/1` = `{"0": 10, "1": 4, "2": 6}`, deltas `{"0": 4, "1": 1, "2": 3}`, bronze=8, silver=8, quarantine=0). Silver `event_id` parity matched `batch0.jsonl` (10/10) and `batch1.jsonl` (8/8) with zero overlap (18/18 unique).
- **Run 2 (idle `TEST_RESUME=1`, no new messages):** `_validate_resume()` passed (`batch_ids=[0, 1]`). Three consecutive 30s monitor polls kept `startOffset == endOffset == {"2": 6, "1": 4, "0": 10}` with `numInputRows=0`; no `batch_id=2` directory, offset, commit, or manifest was created.

**Follow-up isolated `SIGKILL` & read-only prod checks (2026-12-23 — see §14):**
- Mid-batch `SIGKILL` caught active `.batch_id=1.staging.attempt-*` directories across Bronze, Silver, and Quarantine before `commits/1`; `TEST_RESUME=1` failed closed (`rc=1`) with `RuntimeError: Resume mode: leftover staging directory detected...`, leaving `batch_id=0` intact (6/6 unique Silver) and preserving all `.staging.` directories for manual intervention.
- Read-only inspection of `/financial-intelligence/million_run/checkpoints/transactions` confirmed `metadata` (`d8bb6610-9825-4498-90e9-a0cef1e89826`), `sources/0`, and 5 matched `v1` `offsets/`–`commits/` pairs (`0`–`4`, `transactions-million`, 3 partitions, monotonic end offsets `1000000`–`1000004`, `nextBatchWatermarkMs: 0`).

**Remaining limitations:**
- Manual cleanup of leftover `.staging.` directories and subsequent replay/completion of `batch_id=1` was **not** executed live.
- Mid-rename partial publication (some layers promoted to `batch_id=1`, others not) was **not** simulated live (covered by unit tests).
- Does **not** verify checkpoint compatibility across Spark or schema upgrades, or live Spark deserialization/restart against the untouched production checkpoint.
- Micro-batches take ~185–210s in `local[2]` WSL against a 10s trigger interval.

**Follow-up:** Keep manual replay, mid-rename drills, and live production checkpoint recovery tests separately scoped; never run destructive recovery against production topics, HDFS paths, or checkpoints.

## 9. VERIFICATION COMMANDS EXECUTED

```bash
# HDFS health
hdfs dfsadmin -report
hdfs fsck /

# Data verification
hdfs dfs -ls -R /financial-intelligence/million_run/{bronze,silver,quarantine}/
hdfs dfs -cat /financial-intelligence/million_run/checkpoints/transactions/metadata

# Source data
python3 -c "import json; ... validate 1M records ..."

# Silver quality
spark.read.parquet(.../batch_id=0).count() → 1,000,000
null checks, duplicate checks, amount reconciliation

# Analytics
cat /home/yash/financial-intelligence-dashboard-data/hive_reports/city_summary/000000_0
```

---

## 10. CONCLUSION

**Phase 1 Audit: COMPLETE — ALL CRITICAL CHECKS PASSED**

The platform's data integrity is verified:
- 1M source records → 1M Silver records (0 loss)
- 0 invalid in million-run → 0 Quarantine in batch_id=0
- Checkpoint intact for recovery
- Analytics fully reconciled
- HDFS healthy; under-replication is YARN artifact, not data issue

**Ready for Phase 2: Data Engineering Pipeline Hardening**

---

## 11. ISOLATED INTEGRATION TEST — 2026-11-05

This section documents a single isolated integration run of the hardened
streaming processor (`streaming/transaction_stream_hardened.py`) executed on
2026-11-05. It is recorded separately from the production million-run audit
above and does **not** alter any historical production totals.

**Scope:** A fresh isolated test topic and a fresh output base under the
isolated test namespace were used. The production checkpoint, production
`transactions-million` topic, and production `/financial-intelligence/million_run`
data were not touched.

**Batch results (single micro-batch):**

| Layer | Records | Notes |
|-------|---------|-------|
| Bronze | 7 | Raw Kafka records + processing metadata |
| Silver | 5 | Records that passed all validation checks |
| Quarantine | 2 | Records rejected by data-quality checks |

**Validation split:** 5 valid, 2 invalid. The two quarantined records were
rejected by specific data-quality rules:
- `txn-iso-006`: invalid city
- `txn-iso-007`: amount above maximum

This confirms the Bronze/Silver/Quarantine separation and the commit-marker
publication path behave correctly on a small controlled input.

**Reconciliation:** Bronze (7) = Silver (5) + Quarantine (2). No records were
lost or duplicated; the staged Parquet count checks matched the expected
counts before publication.

---

## 12. ANOMALY DETECTION — TRANSACTION-GRAIN vs CUSTOMER-GRAIN

The anomaly pipeline produces two different counts for the same underlying
rule, and the difference is a **grain (row semantics) difference, not a bug**.

**Rule:** `HIGH_CUSTOMER_ACTIVITY` — a customer is flagged when their
transaction count reaches or exceeds the threshold of **68 transactions**
(`analytics/anomaly_detection.py` line 35, `analytics/consolidated/anomaly_rules.py`
line 68). The threshold is a fixed business constant; it is not derived from
the dataset.

**Two output grains:**

| Source | Count | Grain | Description |
|--------|-------|-------|-------------|
| `analytics/anomaly_detection.py` (v3) → `anomalies_v3/high_activity_customers` | 181 | **Customer** | One row per flagged customer (`customer_id`, `transaction_count`, `total_amount`, `anomaly_type`) |
| `analytics/consolidated/runner.py` → `HIGH_CUSTOMER_ACTIVITY` | 12,658 | **Transaction** | One row per transaction belonging to any flagged customer (the rule is joined back to the transaction stream) |

**Why both are correct:** Both read the same 1M-record Silver dataset
(`batch_id=0`). The consolidated runner flags *every transaction* of a
high-activity customer, so its row count is the sum of transaction counts
across all 181 flagged customers. The production script counts *distinct
customers*. Same rule, different output grain.

**How to apply:** When comparing anomaly counts, always check the output grain
before concluding a discrepancy. The consolidated runner's
`high_activity_customers` count is intentionally transaction-grain; the
dashboard's is customer-grain. Neither should be treated as an inconsistency
to "fix."

**Dashboard status:** The dashboard JSON reads `anomalies_v3` via
`export_dashboard_data.py` and is current and correct — its 181 is the
customer-grain count.

---

## 13. ISOLATED CHECKPOINT RECOVERY INTEGRATION TEST — 2026-12-23

This section records the live isolated checkpoint-recovery test executed on
2026-12-23 via `spark-submit --master local[2]` invoking
`streaming/run_hardened_stream.py` with the pinned Spark 3.5.6 Kafka connector
JARs. (Invoked directly because `streaming/run_hardened_stream.sh:37` still
referenced `test_hardened_stream.py` at run time; patched afterward.)

**Isolation & resources:**
- Kafka topic: `transactions-iso-ckpt-20261223-154514` (3 partitions, RF=1)
- HDFS base: `hdfs://localhost:9000/financial-intelligence/testing/ckpt-recovery-20261223-154514`
- Checkpoint: `.../checkpoints/transactions` (metadata ID `15b4ba72-d263-4a98-8e03-83a0c7276e0e`)
- Existing `transactions` topic, `/financial-intelligence/million_run` data and checkpoint, and earlier `/financial-intelligence/testing/` directories (`run-20261105-162914`, `restart-20261106-141500`) were untouched.

**Run-by-run verification:**

| Run | Mode | Offsets (p0 / p1 / p2) | Bronze | Silver | Quarantine | Outcome |
|-----|------|------------------------|--------|--------|------------|---------|
| Run 0 | Clean (`TEST_RESUME` unset) | `6 / 3 / 3` (total 12) | 12 | 10 | 2 | Committed `batch_id=0`; stopped via `SIGTERM` (exit 143) |
| Run 1 | Resume (`TEST_RESUME=1`) | `10 / 4 / 6` (+4 / +1 / +3 = +8) | 8 | 8 | 0 | `_validate_resume` passed (`[0]`); committed `batch_id=1`; stopped via `SIGTERM` (exit 143) |
| Run 2 | Idle resume (`TEST_RESUME=1`) | `10 / 4 / 6` (0 new rows) | — | — | — | `_validate_resume` passed (`[0, 1]`); 3 polls at `numInputRows=0`; no `batch_id=2` created |

**Data & layout verification:**
- `batch_id=0` quarantine captured both injected bad messages: `not-valid-json` (p0 offset 4) and `txn-bad-001` with `amount=-50.0` (p0 offset 5).
- Silver `batch_id=0` matched `batch0.jsonl` exactly (10/10 unique); silver `batch_id=1` matched `batch1.jsonl` exactly (8/8 unique); cross-batch overlap was empty (`set()`, 18/18 unique combined).
- HDFS `bronze/transactions`, `silver/transactions`, `quarantine/transactions`, `commits`, `checkpoints/transactions/offsets`, and `checkpoints/transactions/commits` contain only batches `0` and `1` with `_SUCCESS` markers and no leftover `.staging.` directories.
- Both active runs completed cleanly despite `WARN DataSource: All paths were ignored` on the three `.staging.attempt-*` directories before publication, and batch durations were `200.67s` (batch 0) and `185.21s` (batch 1) against the 10s trigger interval.

---

## 14. ISOLATED WRAPPER SMOKE TEST, MID-BATCH SIGKILL DRILL & PROD CHECKPOINT READ-ONLY CHECK — 2026-12-23

This section records the follow-up verification completed later on 2026-12-23,
using a temporary isolated KRaft broker (`/tmp/iso_kraft_20261223-163538`,
`cluster_id=KKx9o1v5TiqiMu6u9t8Yew`) so existing `/home/yash/kafka-data` and
`/home/yash/kafka-zk-data` directories were untouched.

### 14.1 Production checkpoint read-only check
- Path: `hdfs://localhost:9000/financial-intelligence/million_run/checkpoints/transactions` (read-only `hdfs dfs -ls` / `-cat` only; no Spark process started against production).
- `metadata`: `{"id": "d8bb6610-9825-4498-90e9-a0cef1e89826"}`; `sources/0` present.
- `offsets/` and `commits/`: 5 matched `v1` pairs (`0`–`4`) for `transactions-million` (3 partitions), monotonic total end offsets `1000000` → `1000001` → `1000002` → `1000003` → `1000004`, each with `nextBatchWatermarkMs: 0`.
- **Limit:** Establishes metadata/log structural consistency only — live Spark deserialization and restart against production remain unverified.

### 14.2 Isolated smoke test & mid-batch `SIGKILL` fail-closed drill
- Topic: `transactions-iso-sigkill-20261223-163538` (3 partitions, RF=1)
- HDFS base: `hdfs://localhost:9000/financial-intelligence/testing/sigkill-drill-20261223-163538`
- Checkpoint: `.../checkpoints/transactions`
- Entrypoints tested: `python -m producer.send_test_file` and `./streaming/run_hardened_stream.sh` (post-`9f15089`).

**Run summary:**

| Step | Action | Result |
|------|--------|--------|
| Validation pre-check | Non-UUIDv4 fixture IDs (`b0-evt-00-...`) sent via `send_test_file.py` | Correctly rejected (`sent=0, failed=6` per batch; `Invalid event_id: expected canonical UUID v4`) |
| `batch0` + Run 0 | 6 valid UUIDv4 records sent via `send_test_file.py`; clean `./streaming/run_hardened_stream.sh` | Committed `batch_id=0` (`261.3s` poll; `total=6 valid=6 invalid=0 time=210.39s`), logged `Commit marker published for batch 0`, handled `SIGTERM` (`Received signal 15, initiating graceful shutdown...`) |
| `batch1` + Run 1 | 6 valid UUIDv4 records sent via `send_test_file.py`; `TEST_RESUME=1` killed with `SIGKILL` | `offsets/1` appeared at `171.7s`; `.batch_id=1.staging.attempt-*` detected across Bronze, Silver, and Quarantine at `+100.9s`; `SIGKILL` fired before `commits/1` or any `batch_id=1` publication |
| Run 2 (recovery check) | `TEST_RESUME=1` restarted via `./streaming/run_hardened_stream.sh` | **Failed closed** (`rc=1`, `104.3s`) with `RuntimeError: Resume mode: leftover staging directory detected at .../bronze/transactions/.batch_id=1.staging.attempt-8496185866764ecc8df0f81bb80381e0-bronze. Previous run may have failed.` |

**Post-crash HDFS & parity verification:**
- `batch_id=0` intact: `bronze=6`, `silver=6` (`6/6` unique, `missing=0`, `extra=0`), `quarantine=0`, `commits/batch_id=0/manifest.json` present.
- `batch_id=1` unpublished across Bronze, Silver, Quarantine (`AnalysisException`), and `commits/`; checkpoint `commits/` contains only `0`; `offsets/` contains `0` and `1`.
- All three `.batch_id=1.staging.attempt-*` directories remained intact (not auto-deleted), confirming fail-closed behavior requiring manual intervention.

**Notes / limits:**
- Manual cleanup of the `.staging.` directories + replay of `batch_id=1` and mid-rename partial publication were not executed live.
- `COMMITS_BASE` in `streaming/transaction_stream_hardened.py:111` is retained (monkeypatched by `streaming/test_restart_recovery.py:62` and `streaming/test_transaction_stream_batch.py:53`).
- Docker Desktop WSL integration is currently disabled in this WSL2 distro (Phase 8 remains `NOT STARTED`).
