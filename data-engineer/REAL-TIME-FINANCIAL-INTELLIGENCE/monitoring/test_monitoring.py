#!/usr/bin/env python3
"""Unit and loopback integration tests for Phase 7 monitoring modules."""

from __future__ import annotations

import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from monitoring.alerts import AlertThresholds, evaluate_alerts, summarize_status
from monitoring.health_check import (
    check_kafka_tcp,
    exit_code_for_status,
    parse_hdfs_ls,
    parse_offset_file,
    run_health_check,
)
from monitoring.metrics import MetricsRegistry, PipelineMetrics, extract_alert_metrics
from monitoring.metrics_server import MetricsHTTPServer
from monitoring.structured_log import JsonLogFormatter, log_event


def _write_offset_file(path: Path, batch_id: int, topic: str, offsets: dict[str, int]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "v1",
        json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": 1700000000000 + batch_id * 1000}),
        json.dumps({topic: offsets}),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_healthy_checkpoint(base: Path, topic: str = "transactions-iso-test") -> tuple[Path, Path]:
    ckpt = base / "checkpoints" / "transactions"
    ckpt.mkdir(parents=True, exist_ok=True)
    (ckpt / "metadata").write_text('{"id":"test-ckpt-id"}\n', encoding="utf-8")
    (ckpt / "sources" / "0").mkdir(parents=True, exist_ok=True)
    (ckpt / "commits").mkdir(parents=True, exist_ok=True)
    _write_offset_file(ckpt / "offsets" / "0", 0, topic, {"0": 2, "1": 2, "2": 2})
    _write_offset_file(ckpt / "offsets" / "1", 1, topic, {"0": 4, "1": 4, "2": 4})
    (ckpt / "commits" / "0").write_text('v1\n{"nextBatchWatermarkMs":0}\n', encoding="utf-8")
    (ckpt / "commits" / "1").write_text('v1\n{"nextBatchWatermarkMs":0}\n', encoding="utf-8")
    for layer in ("bronze/transactions", "silver/transactions", "quarantine/transactions", "commits"):
        (base / layer / "batch_id=0").mkdir(parents=True, exist_ok=True)
        (base / layer / "batch_id=1").mkdir(parents=True, exist_ok=True)
    return ckpt, base


class TestMetricsRegistry:
    def test_counter_gauge_and_prometheus_format(self):
        reg = MetricsRegistry()
        reg.inc("fi_events_total", 3, help_text="Events processed.", labels={"env": 'prod"1', "note": "a\nb\\c"})
        reg.inc("fi_events_total", 2, labels={"env": 'prod"1', "note": "a\nb\\c"})
        reg.set_gauge("fi_last_ts", 1766500000.25, help_text="Timestamp.", labels={"pipeline": "tx"})
        reg.set_gauge("fi_zero", -0.0)
        reg.set_gauge("fi_inf", float("inf"))
        reg.set_gauge("fi_nan", float("nan"))

        prom = reg.render_prometheus()
        assert "# HELP fi_events_total Events processed." in prom
        assert "# TYPE fi_events_total counter" in prom
        assert 'fi_events_total{env="prod\\"1",note="a\\nb\\\\c"} 5' in prom
        assert 'fi_last_ts{pipeline="tx"} 1766500000.25' in prom
        assert "fi_zero 0" in prom
        assert "fi_inf +Inf" in prom
        assert "fi_nan NaN" in prom
        assert prom.endswith("\n")

    def test_counter_rejects_negative_and_type_conflict(self):
        reg = MetricsRegistry()
        with pytest.raises(ValueError):
            reg.inc("bad_counter", -1)
        reg.inc("same_name", 1)
        with pytest.raises(ValueError):
            reg.set_gauge("same_name", 1)

    def test_histogram_cumulative_buckets(self):
        reg = MetricsRegistry()
        reg.observe("fi_dur_s", 5.0, buckets=(1.0, 10.0, 30.0))
        reg.observe("fi_dur_s", 25.0, buckets=(1.0, 10.0, 30.0))
        prom = reg.render_prometheus()
        assert 'fi_dur_s_bucket{le="1"} 0' in prom
        assert 'fi_dur_s_bucket{le="10"} 1' in prom
        assert 'fi_dur_s_bucket{le="30"} 2' in prom
        assert 'fi_dur_s_bucket{le="+Inf"} 2' in prom
        assert "fi_dur_s_sum 30" in prom
        assert "fi_dur_s_count 2" in prom

    def test_write_atomic_prom_and_json(self, tmp_path: Path):
        reg = MetricsRegistry()
        reg.inc("fi_batches_total", 1, labels={"pipeline": "transaction_stream"})
        prom_path = reg.write_atomic(tmp_path / "out" / "metrics.prom", fmt="prom")
        json_path = reg.write_atomic(tmp_path / "out" / "metrics.json", fmt="json")
        assert prom_path.is_file()
        assert json_path.is_file()
        assert not [p for p in (tmp_path / "out").iterdir() if p.name.startswith(".")]
        data = json.loads(json_path.read_text(encoding="utf-8"))
        assert "fi_batches_total" in data["counters"]


class TestPipelineMetrics:
    def test_record_lifecycle_and_flush(self, tmp_path: Path):
        pm = PipelineMetrics(
            prom_path=tmp_path / "m.prom",
            json_path=tmp_path / "m.json",
        )
        pm.record_batch_committed(0, total_count=10, valid_count=8, invalid_count=2, duration_seconds=12.5, commit_epoch=1000.0)
        pm.record_batch_skipped(0)
        pm.record_progress(
            {
                "sources": [
                    {
                        "description": "KafkaV2[test]",
                        "inputRowsPerSecond": None,
                        "processedRowsPerSecond": 42.5,
                        "numInputRows": 10,
                    }
                ]
            }
        )
        pm.record_error()
        pm.set_up(False)
        pm.flush()

        alert_m = pm.to_alert_metrics()
        assert alert_m["last_batch_id"] == 0.0
        assert alert_m["quarantine_ratio"] == pytest.approx(0.2)
        assert alert_m["last_batch_duration_seconds"] == pytest.approx(12.5)
        assert alert_m["last_commit_timestamp_seconds"] == pytest.approx(1000.0)
        assert alert_m["stream_errors_total"] == 1.0
        assert alert_m["stream_up"] == 0.0
        assert extract_alert_metrics(json.loads((tmp_path / "m.json").read_text()))["total_records"] == 10.0


class TestStructuredLogging:
    def test_json_formatter_outputs_valid_json(self):
        logger = logging.getLogger("test_structured_fi")
        logger.handlers.clear()
        logger.propagate = False
        records: list[str] = []

        class _MemHandler(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                records.append(self.format(record))

        h = _MemHandler()
        h.setFormatter(JsonLogFormatter(component="streaming"))
        logger.addHandler(h)
        logger.setLevel(logging.INFO)

        log_event(logger, logging.INFO, "batch_committed", batch_id=3, valid=10)
        assert len(records) == 1
        obj = json.loads(records[0])
        assert obj["level"] == "INFO"
        assert obj["component"] == "streaming"
        assert obj["event"] == "batch_committed"
        assert obj["fields"] == {"batch_id": 3, "valid": 10}
        assert obj["ts"].endswith("Z")


class TestAlerts:
    def test_healthy_baseline_no_alerts(self):
        health = {
            "checks": {
                "kafka": {"status": "healthy"},
                "checkpoint": {"status": "healthy", "metadata_exists": True, "missing_commits": [], "monotonic": True},
                "staging": {"leftover_paths": []},
                "freshness": {"last_commit_epoch": 1000.0},
            }
        }
        metrics = {
            "quarantine_ratio": 0.01,
            "last_batch_total": 100,
            "last_batch_duration_seconds": 15.0,
            "last_commit_timestamp_seconds": 1000.0,
            "stream_errors_total": 0,
        }
        alerts = evaluate_alerts(health, metrics=metrics, now_epoch=1050.0)
        assert alerts == []
        assert summarize_status(alerts) == "healthy"

    def test_warning_and_critical_rules(self):
        health = {
            "checks": {
                "kafka": {"status": "critical", "detail": "down", "reachable_brokers": []},
                "checkpoint": {"status": "critical", "metadata_exists": False, "missing_commits": [1], "monotonic": False, "offset_regressions": [{}]},
                "staging": {"leftover_paths": ["p1", "p2"]},
                "freshness": {"last_commit_epoch": 100.0},
            }
        }
        metrics = {
            "quarantine_ratio": 0.25,
            "last_batch_total": 20,
            "last_batch_duration_seconds": 400.0,
            "last_commit_timestamp_seconds": 100.0,
            "stream_errors_total": 2,
        }
        alerts = evaluate_alerts(health, metrics=metrics, now_epoch=2000.0)
        names = {a["name"] for a in alerts}
        assert names == {
            "KafkaBrokerUnreachable",
            "CheckpointMissing",
            "OffsetCommitMismatch",
            "NonMonotonicOffset",
            "LeftoverStagingDetected",
            "CommitStale",
            "QuarantineRateHigh",
            "BatchDurationHigh",
            "StreamErrorsDetected",
        }
        assert summarize_status(alerts) == "critical"

    def test_allow_inflight_batches_emits_warning_not_critical(self):
        health = {
            "checks": {
                "checkpoint": {"status": "critical", "metadata_exists": True, "missing_commits": [2], "monotonic": True},
                "staging": {"leftover_paths": []},
            }
        }
        alerts = evaluate_alerts(
            health,
            thresholds=AlertThresholds(allow_inflight_batches=1, enable_freshness=False),
        )
        assert len(alerts) == 1
        assert alerts[0]["name"] == "OffsetCommitLag"
        assert alerts[0]["severity"] == "warning"

    def test_zero_record_batch_does_not_alert_quarantine(self):
        health = {"checks": {}}
        alerts = evaluate_alerts(
            health,
            metrics={"quarantine_ratio": 0.5, "last_batch_total": 0},
            thresholds=AlertThresholds(enable_freshness=False),
        )
        assert alerts == []


class TestHealthCheck:
    def test_parse_hdfs_ls(self):
        sample = (
            "Found 2 items\n"
            "drwxr-xr-x   - yash supergroup          0 2026-12-23 16:40 hdfs://localhost:9000/a/batch_id=0\n"
            "-rw-r--r--   1 yash supergroup        128 2026-12-23 16:41 hdfs://localhost:9000/a/metadata\n"
        )
        entries = parse_hdfs_ls(sample)
        assert len(entries) == 2
        assert entries[0]["name"] == "batch_id=0" and entries[0]["is_dir"] is True
        assert entries[1]["name"] == "metadata" and entries[1]["is_dir"] is False and entries[1]["size"] == 128

    def test_parse_offset_file(self):
        raw = 'v1\n{"batchWatermarkMs":0}\n{"transactions-million":{"0":10,"1":20}}\n'
        assert parse_offset_file(raw) == {"transactions-million": {"0": 10, "1": 20}}

    def test_healthy_local_fixture(self, tmp_path: Path):
        ckpt, base = _write_healthy_checkpoint(tmp_path)
        now = time.time()
        report = run_health_check(
            checkpoint_uri=str(ckpt),
            data_base_uri=str(base),
            kafka_bootstrap=None,
            now_epoch=now,
        )
        assert report["status"] == "healthy"
        assert exit_code_for_status(report["status"]) == 0
        assert report["checks"]["checkpoint"]["offset_batch_ids"] == [0, 1]
        assert report["checks"]["checkpoint"]["commit_batch_ids"] == [0, 1]
        assert report["checks"]["staging"]["leftover_count"] == 0

    def test_sigkill_leftover_staging_fixture(self, tmp_path: Path):
        ckpt, base = _write_healthy_checkpoint(tmp_path)
        (ckpt / "commits" / "1").unlink()
        for layer in ("bronze/transactions", "silver/transactions", "quarantine/transactions"):
            (base / layer / ".batch_id=1.staging.attempt-abc").mkdir(parents=True)
        report = run_health_check(
            checkpoint_uri=str(ckpt),
            data_base_uri=str(base),
            kafka_bootstrap=None,
            thresholds=AlertThresholds(enable_freshness=False),
        )
        assert report["status"] == "critical"
        assert exit_code_for_status(report["status"]) == 2
        assert report["checks"]["checkpoint"]["missing_commits"] == [1]
        assert report["checks"]["staging"]["leftover_count"] == 3
        alert_names = {a["name"] for a in report["alerts"]}
        assert {"LeftoverStagingDetected", "OffsetCommitMismatch"}.issubset(alert_names)

    def test_non_monotonic_offsets_detected(self, tmp_path: Path):
        ckpt, base = _write_healthy_checkpoint(tmp_path)
        _write_offset_file(ckpt / "offsets" / "1", 1, "transactions-iso-test", {"0": 1, "1": 4, "2": 4})
        report = run_health_check(
            checkpoint_uri=str(ckpt),
            data_base_uri=str(base),
            kafka_bootstrap=None,
            thresholds=AlertThresholds(enable_freshness=False),
        )
        assert report["checks"]["checkpoint"]["monotonic"] is False
        assert "NonMonotonicOffset" in {a["name"] for a in report["alerts"]}

    def test_kafka_tcp_reachable_and_unreachable(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.bind(("127.0.0.1", 0))
        srv.listen(1)
        port = srv.getsockname()[1]
        stop = threading.Event()

        def _accept() -> None:
            srv.settimeout(0.2)
            while not stop.is_set():
                try:
                    conn, _ = srv.accept()
                    conn.close()
                except socket.timeout:
                    pass

        t = threading.Thread(target=_accept, daemon=True)
        t.start()
        try:
            ok = check_kafka_tcp(f"127.0.0.1:{port}", timeout=1.0)
            assert ok["status"] == "healthy"
        finally:
            stop.set()
            t.join(timeout=1.0)
            try:
                srv.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            srv.close()

        # Bound, non-listening socket guarantees RST and prevents self-connect
        closed = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        closed.bind(("127.0.0.1", 0))
        closed_port = closed.getsockname()[1]
        try:
            bad = check_kafka_tcp(f"127.0.0.1:{closed_port}", timeout=0.5)
            assert bad["status"] == "critical"
        finally:
            closed.close()


class TestMetricsHTTPServer:
    def test_endpoints_and_status_codes(self):
        reg = MetricsRegistry()
        reg.inc("fi_test_total", 7, help_text="Test counter.")
        state = {"status": "healthy", "alerts": []}
        server = MetricsHTTPServer(
            host="127.0.0.1",
            port=0,
            registry=reg,
            health_fn=lambda: state,
            health_cache_seconds=0.0,
        )
        port = server.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as resp:
                assert resp.status == 200
                assert "text/plain; version=0.0.4" in resp.headers["Content-Type"]
                assert "fi_test_total 7" in resp.read().decode("utf-8")

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                assert resp.status == 200
                assert json.loads(resp.read().decode("utf-8"))["status"] == "healthy"

            state["status"] = "critical"
            state["alerts"] = [{"name": "Dummy", "severity": "critical", "status": "firing"}]
            with pytest.raises(urllib.error.HTTPError) as exc:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2)
            assert exc.value.code == 503

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/alerts", timeout=2) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                assert data["status"] == "critical"
                assert len(data["alerts"]) == 1

            with pytest.raises(urllib.error.HTTPError) as exc404:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/missing", timeout=2)
            assert exc404.value.code == 404
        finally:
            server.stop()


class TestStreamingOptInHook:
    def test_disabled_by_default_and_enabled_via_env(self, tmp_path: Path, monkeypatch):
        import streaming.transaction_stream_hardened as tsh

        for var in (
            "MONITORING_ENABLED",
            "MONITORING_METRICS_DIR",
            "MONITORING_PROM_PATH",
            "MONITORING_JSON_PATH",
            "MONITORING_METRICS_PORT",
            "MONITORING_JSON_LOGS",
        ):
            monkeypatch.delenv(var, raising=False)
        assert tsh._init_optional_monitor() is None

        monkeypatch.setenv("MONITORING_ENABLED", "1")
        monkeypatch.setenv("MONITORING_METRICS_DIR", str(tmp_path))
        mon = tsh._init_optional_monitor()
        assert mon is not None
        try:
            tsh._notify_monitor(mon, "record_batch_committed", 0, 4, 3, 1, 2.5)
            tsh._notify_monitor(mon, "flush")
            assert (tmp_path / "metrics.prom").is_file()
            assert (tmp_path / "metrics.json").is_file()

            class _Broken:
                def flush(self):
                    raise RuntimeError("boom")

            # Must swallow exceptions so monitoring never breaks streaming commits
            tsh._notify_monitor(_Broken(), "flush")
        finally:
            tsh._notify_monitor(mon, "stop")
