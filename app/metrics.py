"""Tiny thread-safe metrics registry rendered in Prometheus text format.

Hand-rolled on purpose: keeps the dependency footprint minimal for the
air-gapped image.
"""

from __future__ import annotations

import threading


class Metrics:
    _DEFS = [
        ("s3guard_state", "gauge", "Guard state: 0 = normal, 1 = locked"),
        ("s3guard_storage_used_pct", "gauge", "Ceph account usage percent (used/max*100)"),
        ("s3guard_storage_used_bytes", "gauge", "Ceph account used bytes"),
        ("s3guard_storage_max_bytes", "gauge", "Ceph account max quota bytes"),
        ("s3guard_threshold_pct", "gauge", "Configured lock threshold percent"),
        ("s3guard_unlock_threshold_pct", "gauge", "Configured unlock threshold percent"),
        ("s3guard_last_check_timestamp_seconds", "gauge", "Unix time of the last completed check"),
        ("s3guard_last_success_timestamp_seconds", "gauge", "Unix time of the last successful metric evaluation"),
        ("s3guard_consecutive_failures", "gauge", "Consecutive failed checks (Thanos or ClickHouse errors)"),
        ("s3guard_alert", "gauge", "1 when consecutive failures reached the alert limit"),
        ("s3guard_thanos_up", "gauge", "1 when the last Thanos query succeeded"),
        ("s3guard_clickhouse_up", "gauge", "1 when the last ClickHouse interaction succeeded"),
        ("s3guard_dry_run", "gauge", "1 when the guard runs in dry-run mode"),
        ("s3guard_lock_transitions_total", "counter", "Number of normal->locked transitions"),
        ("s3guard_unlock_transitions_total", "counter", "Number of locked->normal transitions"),
        ("s3guard_check_errors_total", "counter", "Total failed checks"),
    ]

    def __init__(self):
        self._lock = threading.Lock()
        self._values = {name: 0.0 for name, _, _ in self._DEFS}

    def set(self, name: str, value: float) -> None:
        with self._lock:
            self._values[name] = float(value)

    def inc(self, name: str, amount: float = 1.0) -> None:
        with self._lock:
            self._values[name] += amount

    def get(self, name: str) -> float:
        with self._lock:
            return self._values[name]

    def render(self) -> str:
        with self._lock:
            values = dict(self._values)
        lines = []
        for name, mtype, help_text in self._DEFS:
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {mtype}")
            value = values[name]
            if value == int(value):
                lines.append(f"{name} {int(value)}")
            else:
                lines.append(f"{name} {value}")
        return "\n".join(lines) + "\n"
