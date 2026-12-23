#!/usr/bin/env python3
"""Read-only health, checkpoint consistency, staging, and freshness checker.

Exit codes:
  0  healthy
  1  warning (degraded)
  2  critical (unhealthy)
"""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from monitoring.alerts import AlertThresholds, evaluate_alerts, summarize_status
from monitoring.metrics import extract_alert_metrics

ListDirFn = Callable[[str], List[Dict[str, Any]]]
ReadTextFn = Callable[[str], Optional[str]]


def _is_hdfs_uri(uri: str) -> bool:
    return uri.startswith("hdfs://")


def _join_uri(base: str, *parts: str) -> str:
    if _is_hdfs_uri(base):
        parsed = urlparse(base)
        joined = posixpath.join(parsed.path.rstrip("/") or "/", *[p.strip("/") for p in parts])
        return f"{parsed.scheme}://{parsed.netloc}{joined}"
    return str(Path(base).joinpath(*parts))


def parse_hdfs_ls(stdout: str) -> List[Dict[str, Any]]:
    """Parse `hdfs dfs -ls` stdout into normalized entry dicts."""
    entries: List[Dict[str, Any]] = []
    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("Found "):
            continue
        parts = line.split(None, 7)
        if len(parts) < 8:
            continue
        perms, _repl, _user, _group, size_s, date_s, time_s, path = parts
        try:
            size = int(size_s)
        except ValueError:
            size = 0
        mtime_epoch: Optional[float] = None
        try:
            mtime_epoch = datetime.strptime(f"{date_s} {time_s}", "%Y-%m-%d %H:%M").timestamp()
        except ValueError:
            mtime_epoch = None
        entries.append(
            {
                "path": path,
                "name": posixpath.basename(path.rstrip("/")),
                "is_dir": perms.startswith("d"),
                "size": size,
                "mtime_epoch": mtime_epoch,
            }
        )
    return entries


def _hdfs_list_dir(uri: str, timeout: int = 15) -> List[Dict[str, Any]]:
    res = subprocess.run(
        ["hdfs", "dfs", "-ls", uri],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if res.returncode != 0:
        return []
    return parse_hdfs_ls(res.stdout)


def _hdfs_read_text(uri: str, timeout: int = 15) -> Optional[str]:
    res = subprocess.run(
        ["hdfs", "dfs", "-cat", uri],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if res.returncode != 0:
        return None
    return res.stdout


def _local_list_dir(path_str: str) -> List[Dict[str, Any]]:
    p = Path(path_str)
    if not p.exists():
        return []
    if p.is_file():
        st = p.stat()
        return [
            {
                "path": str(p),
                "name": p.name,
                "is_dir": False,
                "size": st.st_size,
                "mtime_epoch": st.st_mtime,
            }
        ]
    entries: List[Dict[str, Any]] = []
    for child in sorted(p.iterdir(), key=lambda c: c.name):
        st = child.stat()
        entries.append(
            {
                "path": str(child),
                "name": child.name,
                "is_dir": child.is_dir(),
                "size": st.st_size,
                "mtime_epoch": st.st_mtime,
            }
        )
    return entries


def _local_read_text(path_str: str) -> Optional[str]:
    p = Path(path_str)
    if not p.is_file():
        return None
    try:
        return p.read_text(encoding="utf-8")
    except OSError:
        return None


def _default_lister(uri: str) -> List[Dict[str, Any]]:
    return _hdfs_list_dir(uri) if _is_hdfs_uri(uri) else _local_list_dir(uri)


def _default_reader(uri: str) -> Optional[str]:
    return _hdfs_read_text(uri) if _is_hdfs_uri(uri) else _local_read_text(uri)


def parse_offset_file(text: str) -> Optional[Dict[str, Dict[str, int]]]:
    """Extract {topic: {partition: offset}} from a Spark Structured Streaming offset file."""
    if not text:
        return None
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    # Spark v1 format: "v1", metadata json, offsets json
    for line in reversed(lines):
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        # Skip metadata line containing batchWatermarkMs etc.
        if "batchWatermarkMs" in obj or "batchTimestampMs" in obj:
            continue
        parsed: Dict[str, Dict[str, int]] = {}
        valid = True
        for topic, parts in obj.items():
            if not isinstance(parts, dict):
                valid = False
                break
            pmap: Dict[str, int] = {}
            for p_id, off in parts.items():
                if not isinstance(off, int):
                    valid = False
                    break
                pmap[str(p_id)] = off
            if not valid:
                break
            parsed[str(topic)] = pmap
        if valid and parsed:
            return parsed
    return None


def check_kafka_tcp(bootstrap_servers: str, timeout: float = 2.0) -> Dict[str, Any]:
    """Verify TCP connectivity to at least one Kafka bootstrap broker."""
    brokers = [b.strip() for b in bootstrap_servers.split(",") if b.strip()]
    reachable: List[str] = []
    unreachable: Dict[str, str] = {}
    for broker in brokers:
        if ":" not in broker:
            unreachable[broker] = "invalid host:port"
            continue
        host, port_s = broker.rsplit(":", 1)
        try:
            port = int(port_s)
            with socket.create_connection((host, port), timeout=timeout):
                reachable.append(broker)
        except (OSError, ValueError) as exc:
            unreachable[broker] = str(exc)

    if reachable:
        status = "healthy"
        detail = f"Reachable Kafka broker(s): {', '.join(reachable)}"
    else:
        status = "critical"
        detail = f"No Kafka broker reachable: {unreachable}"
    return {
        "status": status,
        "reachable_brokers": reachable,
        "unreachable_brokers": unreachable,
        "detail": detail,
    }


def check_checkpoint(
    checkpoint_uri: str,
    list_dir: ListDirFn = _default_lister,
    read_text: ReadTextFn = _default_reader,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Inspect Spark checkpoint metadata, offsets/commits parity, and freshness."""
    metadata_uri = _join_uri(checkpoint_uri, "metadata")
    metadata_text = read_text(metadata_uri)
    checkpoint_id = None
    metadata_exists = False
    if metadata_text is not None:
        metadata_exists = True
        try:
            meta_obj = json.loads(metadata_text.strip())
            checkpoint_id = meta_obj.get("id")
        except json.JSONDecodeError:
            checkpoint_id = None

    offset_entries = [
        e for e in list_dir(_join_uri(checkpoint_uri, "offsets")) if e["name"].isdigit()
    ]
    commit_entries = [
        e for e in list_dir(_join_uri(checkpoint_uri, "commits")) if e["name"].isdigit()
    ]

    offset_ids = sorted(int(e["name"]) for e in offset_entries)
    commit_ids = sorted(int(e["name"]) for e in commit_entries)
    missing_commits = sorted(set(offset_ids) - set(commit_ids))
    extra_commits = sorted(set(commit_ids) - set(offset_ids))

    # Check offset monotonicity across consecutive batches
    regressions: List[Dict[str, Any]] = []
    prev_offsets: Optional[Dict[str, Dict[str, int]]] = None
    prev_id: Optional[int] = None
    latest_offsets: Optional[Dict[str, Dict[str, int]]] = None

    for bid in offset_ids:
        raw = read_text(_join_uri(checkpoint_uri, "offsets", str(bid)))
        parsed = parse_offset_file(raw or "")
        if parsed is None:
            continue
        if prev_offsets is not None:
            for topic, parts in prev_offsets.items():
                curr_parts = parsed.get(topic, {})
                for p_id, old_val in parts.items():
                    new_val = curr_parts.get(p_id)
                    if new_val is None or new_val < old_val:
                        regressions.append(
                            {
                                "from_batch": prev_id,
                                "to_batch": bid,
                                "topic": topic,
                                "partition": p_id,
                                "prev": old_val,
                                "curr": new_val,
                            }
                        )
        prev_offsets = parsed
        prev_id = bid
        latest_offsets = parsed

    monotonic = len(regressions) == 0

    latest_commit_epoch: Optional[float] = None
    if commit_entries:
        epochs = [e["mtime_epoch"] for e in commit_entries if isinstance(e.get("mtime_epoch"), (int, float))]
        if epochs:
            latest_commit_epoch = max(epochs)

    if not metadata_exists:
        status = "critical"
    elif extra_commits or not monotonic or missing_commits:
        status = "critical"
    elif not commit_ids:
        status = "warning"
    else:
        status = "healthy"

    ckpt_result = {
        "status": status,
        "path": checkpoint_uri,
        "metadata_exists": metadata_exists,
        "checkpoint_id": checkpoint_id,
        "offset_batch_ids": offset_ids,
        "commit_batch_ids": commit_ids,
        "missing_commits": missing_commits,
        "extra_commits": extra_commits,
        "monotonic": monotonic,
        "offset_regressions": regressions,
        "latest_offsets": latest_offsets,
    }
    freshness_result = {
        "last_commit_batch_id": commit_ids[-1] if commit_ids else None,
        "last_commit_epoch": latest_commit_epoch,
        "last_commit_iso": (
            datetime.fromtimestamp(latest_commit_epoch, tz=timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
            if latest_commit_epoch is not None
            else None
        ),
    }
    return ckpt_result, freshness_result


def check_leftover_staging(
    data_base_uri: str,
    list_dir: ListDirFn = _default_lister,
) -> Dict[str, Any]:
    """Scan Bronze/Silver/Quarantine/commits directories for leftover .staging. entries."""
    subdirs = (
        "bronze/transactions",
        "silver/transactions",
        "quarantine/transactions",
        "commits",
    )
    leftover: List[str] = []
    for rel in subdirs:
        target = _join_uri(data_base_uri, rel)
        for entry in list_dir(target):
            if ".staging." in entry["name"]:
                leftover.append(entry["path"])
    return {
        "status": "critical" if leftover else "healthy",
        "scanned_subdirs": list(subdirs),
        "leftover_count": len(leftover),
        "leftover_paths": sorted(leftover),
    }


def load_metrics_summary(
    metrics_json_path: Optional[str | Path],
    pipeline: str = "transaction_stream",
) -> Optional[dict]:
    if not metrics_json_path:
        return None
    p = Path(metrics_json_path)
    if not p.is_file():
        return None
    try:
        snapshot = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(snapshot, dict):
        return None
    return extract_alert_metrics(snapshot, pipeline=pipeline)


def run_health_check(
    checkpoint_uri: Optional[str] = None,
    data_base_uri: Optional[str] = None,
    kafka_bootstrap: Optional[str] = None,
    metrics_json_path: Optional[str | Path] = None,
    metrics_override: Optional[dict] = None,
    thresholds: Optional[AlertThresholds] = None,
    pipeline: str = "transaction_stream",
    list_dir: Optional[ListDirFn] = None,
    read_text: Optional[ReadTextFn] = None,
    kafka_timeout: float = 2.0,
    now_epoch: Optional[float] = None,
) -> Dict[str, Any]:
    """Run all configured read-only checks and evaluate alerts."""
    now = time.time() if now_epoch is None else float(now_epoch)
    lister = list_dir or _default_lister
    reader = read_text or _default_reader

    checks: Dict[str, Any] = {}
    if kafka_bootstrap:
        checks["kafka"] = check_kafka_tcp(kafka_bootstrap, timeout=kafka_timeout)
    else:
        checks["kafka"] = {"status": "skipped", "detail": "Kafka check skipped."}

    if checkpoint_uri:
        ckpt_res, fresh_res = check_checkpoint(checkpoint_uri, list_dir=lister, read_text=reader)
        checks["checkpoint"] = ckpt_res
        checks["freshness"] = fresh_res
    else:
        checks["checkpoint"] = {"status": "skipped", "detail": "Checkpoint check skipped."}
        checks["freshness"] = {"status": "skipped", "last_commit_epoch": None}

    if data_base_uri:
        checks["staging"] = check_leftover_staging(data_base_uri, list_dir=lister)
    else:
        checks["staging"] = {
            "status": "skipped",
            "leftover_count": 0,
            "leftover_paths": [],
        }

    metrics = metrics_override if metrics_override is not None else load_metrics_summary(
        metrics_json_path, pipeline=pipeline
    )
    alerts = evaluate_alerts(
        {"checks": checks},
        metrics=metrics,
        thresholds=thresholds,
        now_epoch=now,
    )
    status = summarize_status(alerts)

    # Ensure critical checkpoint/staging checks propagate even if no freshness alert fired
    for key in ("kafka", "checkpoint", "staging"):
        c_status = checks.get(key, {}).get("status")
        if c_status == "critical":
            status = "critical"
        elif c_status == "warning" and status == "healthy":
            status = "warning"

    return {
        "checked_at": datetime.fromtimestamp(now, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "status": status,
        "checks": checks,
        "metrics": metrics,
        "alerts": alerts,
    }


def exit_code_for_status(status: str) -> int:
    if status == "healthy":
        return 0
    if status == "warning":
        return 1
    return 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only health check for Real-Time Financial Intelligence pipeline."
    )
    parser.add_argument("--checkpoint", help="Spark checkpoint URI (hdfs:// or local path).")
    parser.add_argument("--data-base", help="Pipeline HDFS/local base path to scan for .staging. dirs.")
    parser.add_argument("--kafka", default="localhost:9092", help="Comma-separated host:port brokers.")
    parser.add_argument("--skip-kafka", action="store_true", help="Skip Kafka TCP reachability check.")
    parser.add_argument("--metrics-json", help="Optional MetricsRegistry JSON snapshot path.")
    parser.add_argument("--pipeline", default="transaction_stream", help="Pipeline label value.")
    parser.add_argument("--disable-freshness", action="store_true", help="Disable commit staleness alerts.")
    parser.add_argument("--stale-warn-seconds", type=float, default=300.0)
    parser.add_argument("--stale-crit-seconds", type=float, default=900.0)
    parser.add_argument("--allow-inflight-batches", type=int, default=0)
    parser.add_argument("--quarantine-warn", type=float, default=0.05)
    parser.add_argument("--quarantine-crit", type=float, default=0.20)
    parser.add_argument("--json", action="store_true", help="Emit JSON report to stdout.")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    thresholds = AlertThresholds(
        quarantine_ratio_warn=args.quarantine_warn,
        quarantine_ratio_crit=args.quarantine_crit,
        commit_staleness_warn_s=args.stale_warn_seconds,
        commit_staleness_crit_s=args.stale_crit_seconds,
        allow_inflight_batches=args.allow_inflight_batches,
        enable_freshness=not args.disable_freshness,
    )
    report = run_health_check(
        checkpoint_uri=args.checkpoint,
        data_base_uri=args.data_base,
        kafka_bootstrap=None if args.skip_kafka else args.kafka,
        metrics_json_path=args.metrics_json,
        thresholds=thresholds,
        pipeline=args.pipeline,
    )
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(f"STATUS: {report['status'].upper()} ({report['checked_at']})")
        for name in ("kafka", "checkpoint", "staging", "freshness"):
            chk = report["checks"].get(name, {})
            print(f"  {name}: {chk.get('status', 'n/a')}")
        if report["alerts"]:
            print("ALERTS:")
            for alert in report["alerts"]:
                print(f"  [{alert['severity'].upper()}] {alert['name']}: {alert['summary']}")
        else:
            print("ALERTS: none")
    return exit_code_for_status(report["status"])


if __name__ == "__main__":
    sys.exit(main())
