#!/usr/bin/env python3
"""Pure-Python alert rule evaluator for pipeline health and SLO checks."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Mapping, Optional


@dataclass(frozen=True)
class AlertThresholds:
    """Configurable SLO and operational alert thresholds."""

    quarantine_ratio_warn: float = 0.05
    quarantine_ratio_crit: float = 0.20
    commit_staleness_warn_s: float = 300.0
    commit_staleness_crit_s: float = 900.0
    batch_duration_warn_s: float = 120.0
    batch_duration_crit_s: float = 300.0
    stream_errors_crit: int = 1
    allow_inflight_batches: int = 0
    enable_freshness: bool = True


def _alert(
    name: str,
    severity: str,
    summary: str,
    value: Any,
    threshold: Any,
) -> dict:
    return {
        "name": name,
        "severity": severity,
        "status": "firing",
        "summary": summary,
        "value": value,
        "threshold": threshold,
    }


def evaluate_alerts(
    health_report: Mapping[str, Any],
    metrics: Optional[Mapping[str, Any]] = None,
    thresholds: Optional[AlertThresholds] = None,
    now_epoch: Optional[float] = None,
) -> list[dict]:
    """Evaluate operational and SLO rules from health checks and metrics."""
    th = thresholds or AlertThresholds()
    now = time.time() if now_epoch is None else float(now_epoch)
    alerts: list[dict] = []
    checks = health_report.get("checks", {}) if isinstance(health_report, Mapping) else {}

    # 1. Kafka reachability
    kafka = checks.get("kafka") or {}
    if kafka.get("status") == "critical":
        alerts.append(
            _alert(
                "KafkaBrokerUnreachable",
                "critical",
                kafka.get("detail") or "No configured Kafka broker is reachable over TCP.",
                kafka.get("reachable_brokers", []),
                ">=1 reachable broker",
            )
        )

    # 2. Checkpoint metadata / parity / monotonicity
    ckpt = checks.get("checkpoint") or {}
    if ckpt.get("status") != "skipped":
        if ckpt.get("metadata_exists") is False:
            alerts.append(
                _alert(
                    "CheckpointMissing",
                    "critical",
                    "Spark checkpoint metadata file is missing or unreadable.",
                    False,
                    True,
                )
            )
        missing_commits = ckpt.get("missing_commits") or []
        if len(missing_commits) > th.allow_inflight_batches:
            alerts.append(
                _alert(
                    "OffsetCommitMismatch",
                    "critical",
                    f"Checkpoint offsets exist without matching commits: {missing_commits}.",
                    missing_commits,
                    f"<= {th.allow_inflight_batches} unmatched offsets",
                )
            )
        elif missing_commits:
            alerts.append(
                _alert(
                    "OffsetCommitLag",
                    "warning",
                    f"In-flight offset(s) awaiting commit: {missing_commits}.",
                    missing_commits,
                    "0 unmatched offsets",
                )
            )
        if ckpt.get("monotonic") is False:
            alerts.append(
                _alert(
                    "NonMonotonicOffset",
                    "critical",
                    "Spark checkpoint offset totals decreased between consecutive batches.",
                    ckpt.get("offset_regressions") or [],
                    "monotonic non-decreasing",
                )
            )

    # 3. Leftover staging directories
    staging = checks.get("staging") or {}
    leftover = staging.get("leftover_paths") or []
    if len(leftover) > 0:
        alerts.append(
            _alert(
                "LeftoverStagingDetected",
                "critical",
                f"Found {len(leftover)} leftover .staging. directory(ies); manual review required.",
                len(leftover),
                0,
            )
        )

    # 4. Commit freshness
    if th.enable_freshness:
        freshness = checks.get("freshness") or {}
        last_commit_epoch = None
        if metrics and isinstance(metrics.get("last_commit_timestamp_seconds"), (int, float)):
            last_commit_epoch = float(metrics["last_commit_timestamp_seconds"])
        elif isinstance(freshness.get("last_commit_epoch"), (int, float)):
            last_commit_epoch = float(freshness["last_commit_epoch"])

        if last_commit_epoch is not None:
            age_s = max(0.0, now - last_commit_epoch)
            if age_s >= th.commit_staleness_crit_s:
                alerts.append(
                    _alert(
                        "CommitStale",
                        "critical",
                        f"Last committed batch is {age_s:.0f}s old (critical threshold {th.commit_staleness_crit_s:.0f}s).",
                        round(age_s, 1),
                        th.commit_staleness_crit_s,
                    )
                )
            elif age_s >= th.commit_staleness_warn_s:
                alerts.append(
                    _alert(
                        "CommitStale",
                        "warning",
                        f"Last committed batch is {age_s:.0f}s old (warning threshold {th.commit_staleness_warn_s:.0f}s).",
                        round(age_s, 1),
                        th.commit_staleness_warn_s,
                    )
                )

    # 5. Metrics-based SLO rules
    if metrics:
        ratio = metrics.get("quarantine_ratio")
        last_total = metrics.get("last_batch_total")
        if isinstance(ratio, (int, float)) and (last_total is None or float(last_total) > 0):
            r = float(ratio)
            if r >= th.quarantine_ratio_crit:
                alerts.append(
                    _alert(
                        "QuarantineRateHigh",
                        "critical",
                        f"Quarantine ratio {r:.2%} exceeded critical threshold {th.quarantine_ratio_crit:.2%}.",
                        round(r, 4),
                        th.quarantine_ratio_crit,
                    )
                )
            elif r >= th.quarantine_ratio_warn:
                alerts.append(
                    _alert(
                        "QuarantineRateHigh",
                        "warning",
                        f"Quarantine ratio {r:.2%} exceeded warning threshold {th.quarantine_ratio_warn:.2%}.",
                        round(r, 4),
                        th.quarantine_ratio_warn,
                    )
                )

        duration = metrics.get("last_batch_duration_seconds")
        if isinstance(duration, (int, float)):
            d = float(duration)
            if d >= th.batch_duration_crit_s:
                alerts.append(
                    _alert(
                        "BatchDurationHigh",
                        "critical",
                        f"Last batch took {d:.1f}s (critical threshold {th.batch_duration_crit_s:.0f}s).",
                        round(d, 2),
                        th.batch_duration_crit_s,
                    )
                )
            elif d >= th.batch_duration_warn_s:
                alerts.append(
                    _alert(
                        "BatchDurationHigh",
                        "warning",
                        f"Last batch took {d:.1f}s (warning threshold {th.batch_duration_warn_s:.0f}s).",
                        round(d, 2),
                        th.batch_duration_warn_s,
                    )
                )

        errors = metrics.get("stream_errors_total")
        if isinstance(errors, (int, float)) and int(errors) >= th.stream_errors_crit:
            alerts.append(
                _alert(
                    "StreamErrorsDetected",
                    "critical",
                    f"Streaming query recorded {int(errors)} error(s).",
                    int(errors),
                    th.stream_errors_crit,
                )
            )

    return alerts


def summarize_status(alerts: list[dict]) -> str:
    """Collapse firing alerts into healthy / warning / critical."""
    if any(a.get("severity") == "critical" for a in alerts):
        return "critical"
    if any(a.get("severity") == "warning" for a in alerts):
        return "warning"
    return "healthy"
