#!/usr/bin/env python3
"""Stdlib thread-safe metrics registry with Prometheus 0.0.4 and JSON export."""

from __future__ import annotations

import json
import math
import os
import re
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Mapping, Optional, Sequence, Tuple

_METRIC_NAME_RE = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
_LABEL_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

DEFAULT_LATENCY_BUCKETS: Tuple[float, ...] = (
    1.0,
    5.0,
    10.0,
    30.0,
    60.0,
    120.0,
    300.0,
    600.0,
)


def _validate_metric_name(name: str) -> str:
    if not _METRIC_NAME_RE.match(name):
        raise ValueError(f"Invalid Prometheus metric name: {name!r}")
    return name


def _normalize_labels(
    labels: Optional[Mapping[str, object]],
) -> Tuple[Tuple[str, str], ...]:
    if not labels:
        return ()
    items = []
    for k, v in labels.items():
        if not _LABEL_NAME_RE.match(k):
            raise ValueError(f"Invalid Prometheus label name: {k!r}")
        items.append((k, str(v)))
    return tuple(sorted(items))


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_labels(
    labels: Tuple[Tuple[str, str], ...],
    extra: Optional[Tuple[str, str]] = None,
) -> str:
    pairs = list(labels)
    if extra is not None:
        pairs.append(extra)
    if not pairs:
        return ""
    body = ",".join(f'{k}="{_escape_label_value(v)}"' for k, v in pairs)
    return "{" + body + "}"


def _format_float(value: float) -> str:
    v = float(value)
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "+Inf" if v > 0 else "-Inf"
    if v == 0.0:
        return "0"
    if v.is_integer() and abs(v) < 1e15:
        return str(int(v))
    return f"{v:.6f}".rstrip("0").rstrip(".")


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _atomic_write_text(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(path.parent),
        prefix=f".{path.name}.tmp-",
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return path


class MetricsRegistry:
    """Thread-safe registry supporting counters, gauges, and histograms."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._meta: Dict[str, Tuple[str, str]] = {}  # name -> (type, help)
        self._counters: Dict[str, Dict[Tuple[Tuple[str, str], ...], float]] = {}
        self._gauges: Dict[str, Dict[Tuple[Tuple[str, str], ...], float]] = {}
        self._histograms: Dict[
            str, Dict[Tuple[Tuple[str, str], ...], Dict[str, object]]
        ] = {}

    def _register_meta(self, name: str, mtype: str, help_text: str) -> None:
        existing = self._meta.get(name)
        if existing is not None and existing[0] != mtype:
            raise ValueError(
                f"Metric {name!r} already registered as {existing[0]}, not {mtype}"
            )
        if existing is None or (not existing[1] and help_text):
            self._meta[name] = (mtype, help_text)

    def inc(
        self,
        name: str,
        value: float = 1.0,
        help_text: str = "",
        labels: Optional[Mapping[str, object]] = None,
    ) -> None:
        _validate_metric_name(name)
        if value < 0:
            raise ValueError(f"Counter increment must be non-negative: {value}")
        key = _normalize_labels(labels)
        with self._lock:
            self._register_meta(name, "counter", help_text)
            series = self._counters.setdefault(name, {})
            series[key] = series.get(key, 0.0) + float(value)

    def set_gauge(
        self,
        name: str,
        value: float,
        help_text: str = "",
        labels: Optional[Mapping[str, object]] = None,
    ) -> None:
        _validate_metric_name(name)
        key = _normalize_labels(labels)
        with self._lock:
            self._register_meta(name, "gauge", help_text)
            series = self._gauges.setdefault(name, {})
            series[key] = float(value)

    def observe(
        self,
        name: str,
        value: float,
        help_text: str = "",
        labels: Optional[Mapping[str, object]] = None,
        buckets: Sequence[float] = DEFAULT_LATENCY_BUCKETS,
    ) -> None:
        _validate_metric_name(name)
        v = float(value)
        if v < 0:
            raise ValueError(f"Histogram observation must be non-negative: {value}")
        sorted_buckets = tuple(sorted(float(b) for b in buckets))
        key = _normalize_labels(labels)
        with self._lock:
            self._register_meta(name, "histogram", help_text)
            series = self._histograms.setdefault(name, {})
            entry = series.get(key)
            if entry is None:
                entry = {
                    "buckets": {b: 0 for b in sorted_buckets},
                    "count": 0,
                    "sum": 0.0,
                }
                series[key] = entry
            bmap: Dict[float, int] = entry["buckets"]  # type: ignore[assignment]
            for bound in list(bmap.keys()):
                if v <= bound:
                    bmap[bound] += 1
            entry["count"] = int(entry["count"]) + 1  # type: ignore[arg-type]
            entry["sum"] = float(entry["sum"]) + v  # type: ignore[arg-type]

    def get_counter(
        self,
        name: str,
        labels: Optional[Mapping[str, object]] = None,
        default: float = 0.0,
    ) -> float:
        key = _normalize_labels(labels)
        with self._lock:
            return self._counters.get(name, {}).get(key, default)

    def get_gauge(
        self,
        name: str,
        labels: Optional[Mapping[str, object]] = None,
        default: Optional[float] = None,
    ) -> Optional[float]:
        key = _normalize_labels(labels)
        with self._lock:
            return self._gauges.get(name, {}).get(key, default)

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            for name in sorted(self._meta.keys()):
                mtype, help_text = self._meta[name]
                if help_text:
                    lines.append(f"# HELP {name} {_escape_help(help_text)}")
                lines.append(f"# TYPE {name} {mtype}")
                if mtype == "counter":
                    for lkey, val in sorted(self._counters.get(name, {}).items()):
                        lines.append(f"{name}{_format_labels(lkey)} {_format_float(val)}")
                elif mtype == "gauge":
                    for lkey, val in sorted(self._gauges.get(name, {}).items()):
                        lines.append(f"{name}{_format_labels(lkey)} {_format_float(val)}")
                elif mtype == "histogram":
                    for lkey, entry in sorted(self._histograms.get(name, {}).items()):
                        bmap: Dict[float, int] = entry["buckets"]  # type: ignore[assignment]
                        for bound in sorted(bmap.keys()):
                            lbl = _format_labels(lkey, extra=("le", _format_float(bound)))
                            lines.append(f"{name}_bucket{lbl} {bmap[bound]}")
                        lbl_inf = _format_labels(lkey, extra=("le", "+Inf"))
                        lines.append(f"{name}_bucket{lbl_inf} {entry['count']}")
                        lines.append(
                            f"{name}_sum{_format_labels(lkey)} {_format_float(float(entry['sum']))}"  # type: ignore[arg-type]
                        )
                        lines.append(
                            f"{name}_count{_format_labels(lkey)} {entry['count']}"
                        )
        return "\n".join(lines) + ("\n" if lines else "")

    def snapshot(self) -> dict:
        now = time.time()
        counters: dict = {}
        gauges: dict = {}
        histograms: dict = {}
        with self._lock:
            for name, series in sorted(self._counters.items()):
                counters[name] = {
                    "help": self._meta[name][1],
                    "samples": [
                        {"labels": dict(k), "value": v}
                        for k, v in sorted(series.items())
                    ],
                }
            for name, series in sorted(self._gauges.items()):
                gauges[name] = {
                    "help": self._meta[name][1],
                    "samples": [
                        {"labels": dict(k), "value": v}
                        for k, v in sorted(series.items())
                    ],
                }
            for name, series in sorted(self._histograms.items()):
                histograms[name] = {
                    "help": self._meta[name][1],
                    "samples": [
                        {
                            "labels": dict(k),
                            "count": entry["count"],
                            "sum": entry["sum"],
                            "buckets": {
                                _format_float(b): c
                                for b, c in sorted(entry["buckets"].items())  # type: ignore[union-attr]
                            },
                        }
                        for k, entry in sorted(series.items())
                    ],
                }
        return {
            "generated_at": datetime.fromtimestamp(now, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            "epoch_seconds": now,
            "counters": counters,
            "gauges": gauges,
            "histograms": histograms,
        }

    def write_atomic(self, path: str | Path, fmt: str = "prom") -> Path:
        target = Path(path)
        if fmt == "prom":
            payload = self.render_prometheus()
        elif fmt == "json":
            payload = json.dumps(self.snapshot(), indent=2, sort_keys=True) + "\n"
        else:
            raise ValueError(f"Unsupported metrics format: {fmt!r}")
        return _atomic_write_text(target, payload)


def extract_alert_metrics(
    snapshot: Mapping[str, object],
    pipeline: str = "transaction_stream",
) -> dict:
    """Extract flat alert-relevant fields from a MetricsRegistry JSON snapshot."""

    def _find_sample(section: str, metric: str, extra_labels: Optional[dict] = None) -> Optional[float]:
        sec = snapshot.get(section)
        if not isinstance(sec, Mapping):
            return None
        entry = sec.get(metric)
        if not isinstance(entry, Mapping):
            return None
        samples = entry.get("samples")
        if not isinstance(samples, Iterable):
            return None
        target = {"pipeline": pipeline}
        if extra_labels:
            target.update(extra_labels)
        for sample in samples:
            if not isinstance(sample, Mapping):
                continue
            labels = sample.get("labels", {})
            if isinstance(labels, Mapping) and all(labels.get(k) == v for k, v in target.items()):
                val = sample.get("value")
                if isinstance(val, (int, float)):
                    return float(val)
        return None

    return {
        "last_batch_id": _find_sample("gauges", "fi_last_batch_id"),
        "last_commit_timestamp_seconds": _find_sample("gauges", "fi_last_commit_timestamp_seconds"),
        "last_batch_duration_seconds": _find_sample("gauges", "fi_last_batch_duration_seconds"),
        "quarantine_ratio": _find_sample("gauges", "fi_last_quarantine_ratio"),
        "last_batch_total": _find_sample("gauges", "fi_last_batch_records", {"layer": "total"}),
        "total_records": _find_sample("counters", "fi_records_total", {"layer": "total"}),
        "invalid_records": _find_sample("counters", "fi_records_total", {"layer": "invalid"}),
        "stream_errors_total": _find_sample("counters", "fi_stream_errors_total") or 0.0,
        "stream_up": _find_sample("gauges", "fi_stream_up"),
    }


class PipelineMetrics:
    """Semantic observability wrapper for the Spark streaming pipeline."""

    def __init__(
        self,
        pipeline: str = "transaction_stream",
        prom_path: Optional[str | Path] = None,
        json_path: Optional[str | Path] = None,
        registry: Optional[MetricsRegistry] = None,
        http_server: object = None,
    ) -> None:
        self.pipeline = pipeline
        self.prom_path = Path(prom_path) if prom_path else None
        self.json_path = Path(json_path) if json_path else None
        self.registry = registry or MetricsRegistry()
        self._http_server = http_server
        self.set_up(True)

    def _base_labels(self, extra: Optional[Mapping[str, object]] = None) -> Dict[str, object]:
        lbl: Dict[str, object] = {"pipeline": self.pipeline}
        if extra:
            lbl.update(extra)
        return lbl

    def set_up(self, is_up: bool) -> None:
        self.registry.set_gauge(
            "fi_stream_up",
            1.0 if is_up else 0.0,
            help_text="Whether the streaming processor is active (1=up, 0=stopped).",
            labels=self._base_labels(),
        )

    def record_batch_committed(
        self,
        batch_id: int,
        total_count: int,
        valid_count: int,
        invalid_count: int,
        duration_seconds: float,
        commit_epoch: Optional[float] = None,
    ) -> None:
        ts = time.time() if commit_epoch is None else float(commit_epoch)
        ratio = (invalid_count / total_count) if total_count > 0 else 0.0
        dur = max(0.0, float(duration_seconds))

        self.registry.inc(
            "fi_batches_committed_total",
            1.0,
            help_text="Total committed micro-batches.",
            labels=self._base_labels(),
        )
        for layer, count in (
            ("total", total_count),
            ("valid", valid_count),
            ("invalid", invalid_count),
        ):
            self.registry.inc(
                "fi_records_total",
                float(count),
                help_text="Total records committed by layer.",
                labels=self._base_labels({"layer": layer}),
            )
            self.registry.set_gauge(
                "fi_last_batch_records",
                float(count),
                help_text="Record count in the most recently committed batch.",
                labels=self._base_labels({"layer": layer}),
            )

        self.registry.set_gauge(
            "fi_last_batch_id",
            float(batch_id),
            help_text="Batch ID of the most recently committed batch.",
            labels=self._base_labels(),
        )
        self.registry.set_gauge(
            "fi_last_commit_timestamp_seconds",
            ts,
            help_text="Unix epoch seconds of the most recent batch commit.",
            labels=self._base_labels(),
        )
        self.registry.set_gauge(
            "fi_last_batch_duration_seconds",
            dur,
            help_text="Wall-clock processing duration of the last committed batch.",
            labels=self._base_labels(),
        )
        self.registry.set_gauge(
            "fi_last_quarantine_ratio",
            ratio,
            help_text="Invalid/quarantined fraction of the last committed batch.",
            labels=self._base_labels(),
        )
        self.registry.observe(
            "fi_batch_duration_seconds",
            dur,
            help_text="Histogram of committed micro-batch processing durations.",
            labels=self._base_labels(),
        )

    def record_batch_skipped(self, batch_id: int) -> None:
        self.registry.inc(
            "fi_batches_skipped_total",
            1.0,
            help_text="Total batches skipped because a valid commit marker existed.",
            labels=self._base_labels(),
        )
        self.registry.set_gauge(
            "fi_last_skipped_batch_id",
            float(batch_id),
            help_text="Most recently skipped already-committed batch ID.",
            labels=self._base_labels(),
        )

    def record_error(self) -> None:
        self.registry.inc(
            "fi_stream_errors_total",
            1.0,
            help_text="Total streaming query failures encountered.",
            labels=self._base_labels(),
        )

    def record_progress(self, progress: Mapping[str, object]) -> None:
        sources = progress.get("sources") or []
        if not isinstance(sources, Iterable):
            return
        for idx, source in enumerate(sources):
            if not isinstance(source, Mapping):
                continue
            desc = str(source.get("description") or f"source_{idx}")
            in_rate = float(source.get("inputRowsPerSecond") or 0.0)
            proc_rate = float(source.get("processedRowsPerSecond") or 0.0)
            in_rows = float(source.get("numInputRows") or 0.0)
            lbl = self._base_labels({"source": desc})
            self.registry.set_gauge(
                "fi_kafka_input_rows_per_second",
                in_rate,
                help_text="Source input rate reported by Spark lastProgress.",
                labels=lbl,
            )
            self.registry.set_gauge(
                "fi_kafka_processed_rows_per_second",
                proc_rate,
                help_text="Source processed rate reported by Spark lastProgress.",
                labels=lbl,
            )
            self.registry.set_gauge(
                "fi_kafka_last_input_rows",
                in_rows,
                help_text="Input row count in the latest Spark micro-batch progress.",
                labels=lbl,
            )

    def flush(self) -> None:
        if self.prom_path is not None:
            self.registry.write_atomic(self.prom_path, fmt="prom")
        if self.json_path is not None:
            self.registry.write_atomic(self.json_path, fmt="json")

    def to_alert_metrics(self) -> dict:
        return extract_alert_metrics(self.registry.snapshot(), pipeline=self.pipeline)

    def stop(self) -> None:
        if self._http_server is not None and hasattr(self._http_server, "stop"):
            self._http_server.stop()
