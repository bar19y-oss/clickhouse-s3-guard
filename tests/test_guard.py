"""State-machine tests with fake Thanos/ClickHouse clients."""

import pytest

from app.clickhouse import ClickHouseError
from app.config import Config, GuardSettings
from app.guard import Guard, State
from app.metrics import Metrics
from app.thanos import MetricMissing, ThanosError


class FakeThanos:
    def __init__(self):
        self.pct = 50.0
        self.error = None

    def fetch_usage(self):
        if self.error:
            raise self.error
        return (self.pct * 1e9, 100e9, self.pct)


class FakeClickHouse:
    def __init__(self):
        self.locked = False
        self.lock_calls = 0
        self.unlock_calls = 0
        self.error = None

    def is_locked(self):
        if self.error:
            raise self.error
        return self.locked

    def lock(self):
        if self.error:
            raise self.error
        self.locked = True
        self.lock_calls += 1

    def unlock(self):
        if self.error:
            raise self.error
        self.locked = False
        self.unlock_calls += 1

    def lock_statements(self):
        return ["SYSTEM STOP MERGES"]

    def unlock_statements(self):
        return ["SYSTEM START MERGES"]

    def exemption_tables(self):
        return ["system.query_log"]

    def exemption_statements(self, tables):
        return [f"SYSTEM START MERGES{{on_cluster}} {t}" for t in tables]


def make_guard(**guard_kwargs):
    defaults = dict(threshold_pct=90, check_interval_seconds=60,
                    checks_to_lock=2, checks_to_unlock=3,
                    failure_checks_before_alert=3)
    defaults.update(guard_kwargs)
    cfg = Config(guard=GuardSettings(**defaults))
    thanos = FakeThanos()
    ch = FakeClickHouse()
    metrics = Metrics()
    return Guard(cfg, thanos, ch, metrics), thanos, ch, metrics


def test_stays_normal_below_threshold():
    guard, thanos, ch, metrics = make_guard()
    thanos.pct = 85
    for _ in range(5):
        guard.tick()
    assert guard.state == State.NORMAL
    assert ch.lock_calls == 0
    assert metrics.get("s3guard_state") == 0
    assert metrics.get("s3guard_storage_used_pct") == 85


def test_locks_after_consecutive_breaches():
    guard, thanos, ch, _ = make_guard(checks_to_lock=2)
    thanos.pct = 92
    guard.tick()
    assert guard.state == State.NORMAL  # 1/2 breaches
    guard.tick()
    assert guard.state == State.LOCKED
    assert ch.locked
    assert ch.lock_calls == 1


def test_breach_counter_resets_on_dip():
    guard, thanos, ch, _ = make_guard(checks_to_lock=2)
    thanos.pct = 92
    guard.tick()
    thanos.pct = 80
    guard.tick()
    thanos.pct = 92
    guard.tick()
    assert guard.state == State.NORMAL
    assert ch.lock_calls == 0


def test_reasserts_lock_while_locked():
    guard, thanos, ch, _ = make_guard(checks_to_lock=1)
    thanos.pct = 95
    guard.tick()
    assert guard.state == State.LOCKED
    calls_after_lock = ch.lock_calls
    guard.tick()
    guard.tick()
    assert ch.lock_calls == calls_after_lock + 2  # re-asserted every cycle


def test_unlocks_after_consecutive_clears():
    guard, thanos, ch, _ = make_guard(checks_to_lock=1, checks_to_unlock=3)
    thanos.pct = 95
    guard.tick()
    assert guard.state == State.LOCKED
    thanos.pct = 85
    guard.tick()
    guard.tick()
    assert guard.state == State.LOCKED  # 2/3 clears
    guard.tick()
    assert guard.state == State.NORMAL
    assert not ch.locked
    assert ch.unlock_calls == 1


def test_unlock_uses_hysteresis_threshold():
    guard, thanos, ch, _ = make_guard(threshold_pct=90, unlock_threshold_pct=85,
                                      checks_to_lock=1, checks_to_unlock=1)
    thanos.pct = 91
    guard.tick()
    assert guard.state == State.LOCKED
    thanos.pct = 88  # below lock threshold but above unlock threshold
    guard.tick()
    assert guard.state == State.LOCKED
    thanos.pct = 84
    guard.tick()
    assert guard.state == State.NORMAL


def test_holds_state_on_thanos_error():
    guard, thanos, ch, metrics = make_guard(checks_to_lock=1,
                                            failure_checks_before_alert=2)
    thanos.pct = 95
    guard.tick()
    assert guard.state == State.LOCKED
    thanos.error = ThanosError("boom")
    guard.tick()
    assert guard.state == State.LOCKED  # held
    assert metrics.get("s3guard_alert") == 0
    guard.tick()
    assert metrics.get("s3guard_alert") == 1  # 2 consecutive failures
    assert metrics.get("s3guard_thanos_up") == 0
    thanos.error = None
    guard.tick()
    assert metrics.get("s3guard_alert") == 0
    assert metrics.get("s3guard_consecutive_failures") == 0


def test_metric_missing_is_a_failure():
    guard, thanos, _, metrics = make_guard()
    thanos.error = MetricMissing("no data")
    guard.tick()
    assert metrics.get("s3guard_check_errors_total") == 1
    assert guard.state == State.NORMAL


def test_initial_state_derived_from_cluster():
    guard, thanos, ch, metrics = make_guard()
    ch.locked = True  # e.g. guard pod restarted while cluster was locked
    thanos.pct = 95
    guard.tick()
    assert guard.state == State.LOCKED
    assert metrics.get("s3guard_state") == 1


def test_clickhouse_error_during_lock_holds_and_retries():
    guard, thanos, ch, metrics = make_guard(checks_to_lock=1)
    thanos.pct = 95
    guard.tick()  # locked ok
    ch.error = ClickHouseError("node down")
    guard.tick()  # re-assert fails -> failure recorded, state held
    assert guard.state == State.LOCKED
    assert metrics.get("s3guard_clickhouse_up") == 0
    ch.error = None
    guard.tick()
    assert metrics.get("s3guard_clickhouse_up") == 1


def test_dry_run_transitions_without_calls():
    guard, thanos, ch, metrics = make_guard(checks_to_lock=1, dry_run=True)
    thanos.pct = 95
    guard.tick()
    assert guard.state == State.LOCKED
    assert ch.lock_calls == 0
    assert metrics.get("s3guard_dry_run") == 1
