#!/usr/bin/env python3
"""Lightweight stdlib HTTP server exposing /metrics, /health, and /alerts."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from monitoring.alerts import AlertThresholds
from monitoring.health_check import run_health_check
from monitoring.metrics import MetricsRegistry

logger = logging.getLogger(__name__)

PROM_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


class MetricsHTTPServer:
    """Thread-safe wrapper around ThreadingHTTPServer bound to loopback by default."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9108,
        registry: Optional[MetricsRegistry] = None,
        metrics_prom_path: Optional[str | Path] = None,
        health_fn: Optional[Callable[[], Dict[str, Any]]] = None,
        health_cache_seconds: float = 10.0,
    ) -> None:
        self.host = host
        self.port = port
        self.registry = registry
        self.metrics_prom_path = Path(metrics_prom_path) if metrics_prom_path else None
        self.health_fn = health_fn
        self.health_cache_seconds = float(health_cache_seconds)
        self._cache_lock = threading.Lock()
        self._cached_health: Optional[Dict[str, Any]] = None
        self._cached_at: float = 0.0
        self._httpd: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def render_metrics(self) -> str:
        if self.registry is not None:
            return self.registry.render_prometheus()
        if self.metrics_prom_path is not None:
            if self.metrics_prom_path.is_file():
                return self.metrics_prom_path.read_text(encoding="utf-8")
            return (
                "# HELP fi_metrics_file_present Whether the configured .prom file exists.\n"
                "# TYPE fi_metrics_file_present gauge\n"
                "fi_metrics_file_present 0\n"
            )
        return (
            "# HELP fi_metrics_exporter_up Whether the metrics HTTP exporter is running.\n"
            "# TYPE fi_metrics_exporter_up gauge\n"
            "fi_metrics_exporter_up 1\n"
        )

    def get_health(self) -> Dict[str, Any]:
        if self.health_fn is None:
            return {
                "status": "healthy",
                "checks": {},
                "alerts": [],
            }
        now = time.monotonic()
        with self._cache_lock:
            if (
                self._cached_health is not None
                and self.health_cache_seconds > 0
                and (now - self._cached_at) < self.health_cache_seconds
            ):
                return self._cached_health
            result = self.health_fn()
            self._cached_health = result
            self._cached_at = now
            return result

    def _make_handler(self):
        parent = self

        class _Handler(BaseHTTPRequestHandler):
            def _send(self, status: int, body: str, content_type: str) -> None:
                data = body.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self) -> None:  # noqa: N802
                path = self.path.split("?", 1)[0]
                if path == "/metrics":
                    self._send(200, parent.render_metrics(), PROM_CONTENT_TYPE)
                elif path == "/health":
                    report = parent.get_health()
                    code = 503 if report.get("status") == "critical" else 200
                    self._send(code, json.dumps(report, indent=2, sort_keys=True) + "\n", "application/json")
                elif path == "/alerts":
                    report = parent.get_health()
                    payload = {
                        "status": report.get("status", "healthy"),
                        "alerts": report.get("alerts", []),
                    }
                    self._send(200, json.dumps(payload, indent=2, sort_keys=True) + "\n", "application/json")
                elif path == "/":
                    payload = {
                        "service": "financial-intelligence-monitoring",
                        "endpoints": ["/metrics", "/health", "/alerts"],
                    }
                    self._send(200, json.dumps(payload, indent=2) + "\n", "application/json")
                else:
                    self._send(404, json.dumps({"error": "not found"}) + "\n", "application/json")

            def log_message(self, fmt: str, *args: object) -> None:
                logger.debug("%s - %s", self.address_string(), fmt % args)

        return _Handler

    def start(self) -> int:
        if self._httpd is not None:
            return self.bound_port
        self._httpd = ThreadingHTTPServer((self.host, self.port), self._make_handler())
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="fi-metrics-http",
            daemon=True,
        )
        self._thread.start()
        return self.bound_port

    @property
    def bound_port(self) -> int:
        if self._httpd is None:
            return self.port
        return int(self._httpd.server_address[1])

    def stop(self) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            if self._thread is not None:
                self._thread.join(timeout=2.0)
            self._httpd.server_close()
            self._httpd = None
            self._thread = None


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Serve /metrics, /health, and /alerts over HTTP.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind address (default 127.0.0.1).")
    parser.add_argument("--port", type=int, default=9108, help="Bind port (default 9108).")
    parser.add_argument("--prom-file", help="Path to Prometheus .prom file written by PipelineMetrics.")
    parser.add_argument("--metrics-json", help="Path to JSON snapshot written by PipelineMetrics.")
    parser.add_argument("--checkpoint", help="Spark checkpoint URI for /health.")
    parser.add_argument("--data-base", help="Data base URI for leftover .staging. scan.")
    parser.add_argument("--kafka", default="localhost:9092", help="Comma-separated Kafka brokers.")
    parser.add_argument("--skip-kafka", action="store_true")
    parser.add_argument("--disable-freshness", action="store_true")
    parser.add_argument("--health-cache-seconds", type=float, default=10.0)
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    args = build_parser().parse_args(argv)
    thresholds = AlertThresholds(enable_freshness=not args.disable_freshness)

    def _health() -> Dict[str, Any]:
        return run_health_check(
            checkpoint_uri=args.checkpoint,
            data_base_uri=args.data_base,
            kafka_bootstrap=None if args.skip_kafka else args.kafka,
            metrics_json_path=args.metrics_json,
            thresholds=thresholds,
        )

    server = MetricsHTTPServer(
        host=args.host,
        port=args.port,
        metrics_prom_path=args.prom_file,
        health_fn=_health,
        health_cache_seconds=args.health_cache_seconds,
    )
    bound = server.start()
    logger.info("Monitoring HTTP server listening on http://%s:%d", args.host, bound)

    stop_event = threading.Event()

    def _handle(signum: int, _frame: object) -> None:
        logger.info("Received signal %d, stopping metrics server...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)
    try:
        stop_event.wait()
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
