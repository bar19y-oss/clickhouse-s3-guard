"""The guard control loop: evaluate Ceph usage and converge ClickHouse state."""

from __future__ import annotations

import enum
import logging
import time

from .clickhouse import ClickHouseClient, ClickHouseError
from .config import Config
from .metrics import Metrics
from .thanos import ThanosClient, ThanosError

log = logging.getLogger("s3guard.guard")


class State(enum.Enum):
    NORMAL = 0
    LOCKED = 1


class Guard:
    def __init__(self, cfg: Config, thanos: ThanosClient, clickhouse: ClickHouseClient,
                 metrics: Metrics):
        self.cfg = cfg
        self.thanos = thanos
        self.clickhouse = clickhouse
        self.metrics = metrics

        self.state: State | None = None  # unknown until first probe
        self.breach_count = 0
        self.clear_count = 0
        self.consecutive_failures = 0

        g = cfg.guard
        metrics.set("s3guard_threshold_pct", g.threshold_pct)
        metrics.set("s3guard_unlock_threshold_pct", g.unlock_threshold_pct)
        metrics.set("s3guard_dry_run", 1 if g.dry_run else 0)

    # ----------------------------------------------------------------- state

    def _ensure_state(self) -> None:
        """Derive the current state from the cluster on first contact."""
        if self.state is not None:
            return
        try:
            locked = self.clickhouse.is_locked()
            self.metrics.set("s3guard_clickhouse_up", 1)
        except ClickHouseError as exc:
            self.metrics.set("s3guard_clickhouse_up", 0)
            raise
        self.state = State.LOCKED if locked else State.NORMAL
        log.info("initial state derived from cluster: %s", self.state.name)
        self.metrics.set("s3guard_state", self.state.value)

    # ---------------------------------------------------------------- actions

    def _apply_lock(self) -> None:
        if self.cfg.guard.dry_run:
            # Discovery (excluded users, exempt tables) is read-only and
            # therefore safe to perform in dry run.
            try:
                stmts = self.clickhouse.lock_statements()
                stmts += self.clickhouse.exemption_statements(
                    self.clickhouse.exemption_tables())
            except ClickHouseError as exc:
                log.warning("DRY RUN: lock statement discovery failed: %s", exc)
                return
            log.warning("DRY RUN: would apply lock: %s", "; ".join(stmts))
            return
        self.clickhouse.lock()

    def _apply_unlock(self) -> None:
        if self.cfg.guard.dry_run:
            log.warning("DRY RUN: would apply unlock: %s",
                        "; ".join(self.clickhouse.unlock_statements()))
            return
        self.clickhouse.unlock()

    # ------------------------------------------------------------------ tick

    def tick(self) -> None:
        """One evaluation cycle. Never raises."""
        try:
            self._tick_inner()
        except (ThanosError, ClickHouseError) as exc:
            self._record_failure(exc)
        except Exception:  # unexpected bug - log, hold state, keep running
            log.exception("unexpected error in guard tick")
            self._record_failure_generic()
        finally:
            self.metrics.set("s3guard_last_check_timestamp_seconds", time.time())

    def _record_failure(self, exc: Exception) -> None:
        self.consecutive_failures += 1
        self.metrics.inc("s3guard_check_errors_total")
        self.metrics.set("s3guard_consecutive_failures", self.consecutive_failures)
        if isinstance(exc, ThanosError):
            self.metrics.set("s3guard_thanos_up", 0)
        if isinstance(exc, ClickHouseError):
            self.metrics.set("s3guard_clickhouse_up", 0)
        alerting = self.consecutive_failures >= self.cfg.guard.failure_checks_before_alert
        self.metrics.set("s3guard_alert", 1 if alerting else 0)
        level = logging.ERROR if alerting else logging.WARNING
        log.log(level,
                "check failed (%d consecutive, holding state %s): %s",
                self.consecutive_failures,
                self.state.name if self.state else "UNKNOWN", exc)

    def _record_failure_generic(self) -> None:
        self.consecutive_failures += 1
        self.metrics.inc("s3guard_check_errors_total")
        self.metrics.set("s3guard_consecutive_failures", self.consecutive_failures)
        if self.consecutive_failures >= self.cfg.guard.failure_checks_before_alert:
            self.metrics.set("s3guard_alert", 1)

    def _tick_inner(self) -> None:
        self._ensure_state()

        used, maximum, pct = self.thanos.fetch_usage()
        self.metrics.set("s3guard_thanos_up", 1)
        self.metrics.set("s3guard_storage_used_bytes", used)
        self.metrics.set("s3guard_storage_max_bytes", maximum)
        self.metrics.set("s3guard_storage_used_pct", pct)

        g = self.cfg.guard
        if self.state == State.NORMAL:
            if pct >= g.threshold_pct:
                self.breach_count += 1
                log.warning(
                    "storage at %.2f%% >= threshold %.2f%% (breach %d/%d)",
                    pct, g.threshold_pct, self.breach_count, g.checks_to_lock)
            else:
                self.breach_count = 0
            if self.breach_count >= g.checks_to_lock:
                self._transition_to_locked(pct)
        else:  # LOCKED
            if pct < g.unlock_threshold_pct:
                self.clear_count += 1
                log.info(
                    "storage at %.2f%% < unlock threshold %.2f%% (clear %d/%d)",
                    pct, g.unlock_threshold_pct, self.clear_count,
                    g.checks_to_unlock)
            else:
                self.clear_count = 0
            if self.clear_count >= g.checks_to_unlock:
                self._transition_to_normal(pct)
            else:
                # Re-assert the lock every cycle: heals restarted nodes that
                # lost in-memory SYSTEM STOP state.
                self._apply_lock()

        self.metrics.set("s3guard_clickhouse_up", 1)
        # A fully successful cycle clears the failure/alert counters.
        self.consecutive_failures = 0
        self.metrics.set("s3guard_consecutive_failures", 0)
        self.metrics.set("s3guard_alert", 0)
        self.metrics.set("s3guard_last_success_timestamp_seconds", time.time())

    def _transition_to_locked(self, pct: float) -> None:
        log.error(
            "LOCKING cluster: storage %.2f%% breached threshold %.2f%% for %d checks",
            pct, self.cfg.guard.threshold_pct, self.breach_count)
        self._apply_lock()
        self.state = State.LOCKED
        self.breach_count = 0
        self.clear_count = 0
        self.metrics.set("s3guard_state", State.LOCKED.value)
        self.metrics.inc("s3guard_lock_transitions_total")

    def _transition_to_normal(self, pct: float) -> None:
        log.warning(
            "UNLOCKING cluster: storage %.2f%% below unlock threshold %.2f%% for %d checks",
            pct, self.cfg.guard.unlock_threshold_pct, self.clear_count)
        self._apply_unlock()
        self.state = State.NORMAL
        self.breach_count = 0
        self.clear_count = 0
        self.metrics.set("s3guard_state", State.NORMAL.value)
        self.metrics.inc("s3guard_unlock_transitions_total")
