"""Entrypoint: python -m app.main --config /etc/s3guard/config.yaml"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import time

from . import __version__
from .clickhouse import ClickHouseClient
from .config import ConfigError, load
from .guard import Guard
from .metrics import Metrics
from .server import serve
from .thanos import ThanosClient


class JsonFormatter(logging.Formatter):
    def format(self, record):
        entry = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)


def setup_logging(level: str, fmt: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    if fmt == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    # requests/urllib3 are chatty at DEBUG
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="s3guard",
        description="ClickHouse S3 guard: locks the cluster (stop merges/moves/"
                    "TTL, users read-only) when Ceph S3 usage crosses a "
                    "threshold, and unlocks when space is freed.")
    parser.add_argument("--config", help="path to config.yaml "
                        "(default: $S3GUARD_CONFIG or /etc/s3guard/config.yaml)")
    parser.add_argument("--version", action="version", version=__version__)
    args = parser.parse_args(argv)

    try:
        cfg = load(args.config)
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2

    setup_logging(cfg.log.level, cfg.log.format)
    log = logging.getLogger("s3guard")
    log.info("s3guard %s starting (threshold=%.1f%%, unlock=%.1f%%, "
             "interval=%.0fs, cluster=%s, strategy=%s, dry_run=%s)",
             __version__, cfg.guard.threshold_pct, cfg.guard.unlock_threshold_pct,
             cfg.guard.check_interval_seconds, cfg.clickhouse.cluster_name or "-",
             cfg.clickhouse.execution_strategy, cfg.guard.dry_run)

    metrics = Metrics()
    guard = Guard(cfg, ThanosClient(cfg.thanos), ClickHouseClient(cfg.clickhouse),
                  metrics)
    _, ready = serve(metrics, cfg.metrics.port)

    stop = threading.Event()

    def handle_signal(signum, frame):
        log.info("received signal %s, shutting down", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    while not stop.is_set():
        started = time.monotonic()
        guard.tick()
        ready.set()
        elapsed = time.monotonic() - started
        stop.wait(max(1.0, cfg.guard.check_interval_seconds - elapsed))

    log.info("s3guard stopped (state left as-is: %s)",
             guard.state.name if guard.state else "UNKNOWN")
    return 0


if __name__ == "__main__":
    sys.exit(main())
