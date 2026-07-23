"""End-to-end: drive the real guard against a live ClickHouse + mock Thanos.

Assumes a ClickHouse container is reachable on http://localhost:18123 with an
XML-defined 'default' user and an 'admin' user (password 'adminpass') that has
access_management. See config/users-test.xml.

Run: python tests/e2e/run_e2e.py
Exits 0 on success, non-zero on any assertion failure.
"""

import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

from app.clickhouse import ClickHouseClient
from app.config import (ClickHouseActions, ClickHouseConfig, Config,
                        GuardSettings, MetricsConfig, ThanosConfig)
from app.guard import Guard, State
from app.metrics import Metrics
from app.thanos import ThanosClient

CH_HTTP = "http://localhost:18123"

# Shared, mutable usage percentage the mock Thanos reports.
usage = {"pct": 50.0}


def start_mock_thanos():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            import json
            from urllib.parse import parse_qs, urlparse
            q = parse_qs(urlparse(self.path).query).get("query", [""])[0]
            if "used" in q:
                val = usage["pct"]
            else:  # max
                val = 100.0
            body = json.dumps({"status": "success", "data": {
                "resultType": "vector",
                "result": [{"metric": {}, "value": [0, str(val)]}]}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_port}"


def ch_query(sql, user="admin", password="adminpass", **settings):
    params = {"user": user, "password": password, **settings}
    r = requests.post(CH_HTTP, params=params, data=sql.encode(), timeout=30)
    return r.status_code, r.text


def default_insert():
    return ch_query("INSERT INTO t_e2e VALUES ('2026-01-01', 1)",
                    user="default", password="")


def check(name, cond):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {name}")
    if not cond:
        check.failed += 1


check.failed = 0


def main():
    thanos_url = start_mock_thanos()

    # Fresh partitioned table each run (partitions so the locked user can
    # exercise DROP PARTITION).
    ch_query("DROP TABLE IF EXISTS t_e2e SYNC")
    ch_query("CREATE TABLE t_e2e (d Date, x UInt32) ENGINE = MergeTree "
             "PARTITION BY toYYYYMM(d) ORDER BY x")
    # Table for the merge-exemption check (config exempts it below).
    ch_query("DROP TABLE IF EXISTS t_exempt SYNC")
    ch_query("CREATE TABLE t_exempt (x UInt32) ENGINE = MergeTree ORDER BY x")
    # Make sure we start clean (no leftover quota).
    ch_query("DROP QUOTA IF EXISTS s3guard_block_inserts")

    cfg = Config(
        thanos=ThanosConfig(url=thanos_url,
                            query_used="ceph_used", query_max="ceph_max",
                            account="x"),
        clickhouse=ClickHouseConfig(
            host="localhost", port=18123, username="admin", password="adminpass",
            execution_strategy="single_node", cluster_name="",
            # "operator" doesn't exist in the test server - deliberately
            # exercises the filter against system.users.
            excluded_users=["admin", "operator"],
            merge_exempt_tables=["default.t_exempt"],
            actions=ClickHouseActions(kill_insert_queries=False)),
        guard=GuardSettings(threshold_pct=90, checks_to_lock=2,
                            checks_to_unlock=2, check_interval_seconds=1),
        metrics=MetricsConfig(port=0))

    metrics = Metrics()
    guard = Guard(cfg, ThanosClient(cfg.thanos),
                  ClickHouseClient(cfg.clickhouse), metrics)

    # 1) Baseline: below threshold, default can insert.
    usage["pct"] = 50
    guard.tick()
    check("starts NORMAL", guard.state == State.NORMAL)
    code, _ = default_insert()
    check("default INSERT works when normal", code == 200)

    # 2) Cross threshold: needs 2 consecutive breaches.
    usage["pct"] = 95
    guard.tick()
    check("still NORMAL after 1 breach", guard.state == State.NORMAL)
    guard.tick()
    check("LOCKED after 2 breaches", guard.state == State.LOCKED)

    # 3) Locked effects: default INSERT blocked, SELECT allowed.
    # Quota counters start at zero when the lock is created and the check is
    # post-increment, so at most ONE insert can slip through; every one after
    # that must be rejected with QUOTA_EXCEEDED.
    default_insert()  # the potential one-off leak
    code, body = default_insert()
    check("default INSERT blocked when locked",
          code != 200 and "QUOTA_EXCEEDED" in body)
    code, body = default_insert()
    check("default INSERT stays blocked", code != 200)
    code, _ = ch_query("SELECT count() FROM t_e2e", user="default", password="")
    check("default SELECT still works when locked", code == 200)
    # Regression (bug report): under the old readonly=1 profile, HTTP clients
    # that send settings with the query (Grafana etc. always pass
    # add_http_cors_header) failed even on SELECT with "Cannot modify ...
    # setting in readonly mode". The quota lock must not break this.
    code, body = ch_query("SELECT count() FROM t_e2e",
                          user="default", password="",
                          add_http_cors_header=1)
    check("default SELECT with client settings works when locked "
          "(no readonly error)", code == 200 and "READONLY" not in body)

    # Regression (bug report): with merges stopped globally, constantly-written
    # tables (system.*_log) accumulate parts until "too many parts". Exempted
    # tables must keep merging while locked. t_exempt is in
    # merge_exempt_tables; the guard re-enabled its merges during lock().
    for i in range(3):
        ch_query(f"INSERT INTO t_exempt VALUES ({i})")
    code, _ = ch_query("OPTIMIZE TABLE t_exempt FINAL")
    _, parts = ch_query("SELECT count() FROM system.parts "
                        "WHERE table = 't_exempt' AND active FORMAT TSV")
    check("exempt table still merges while locked (parts collapsed)",
          code == 200 and parts.strip() == "1")

    # 4) THE LOCKED USER can free up space themself.
    # Mutation-based deletes (ALTER DELETE / lightweight DELETE) are ACCEPTED
    # but only queue while locked: they run in the merge pool, which
    # SYSTEM STOP MERGES has stopped (deliberately - mutations REWRITE parts,
    # i.e. write new objects to the already-full S3). They execute on unlock.
    # Instant reclamation is DROP PARTITION / TRUNCATE, which work fully.
    code, _ = ch_query("ALTER TABLE t_e2e DELETE WHERE x = 1",
                       user="default", password="")
    check("default ALTER DELETE accepted (queued) when locked", code == 200)
    code, _ = ch_query("DELETE FROM t_e2e WHERE x = 2",
                       user="default", password="",
                       lightweight_deletes_sync=0)
    check("default lightweight DELETE accepted (queued) when locked",
          code == 200)
    code, _ = ch_query("ALTER TABLE t_e2e DROP PARTITION '202601'",
                       user="default", password="")
    check("default DROP PARTITION frees space when locked", code == 200)

    # 5) Admin (excluded) is unaffected either way.
    code, _ = ch_query("INSERT INTO t_e2e VALUES ('2026-02-01', 42)")
    check("admin INSERT works when locked", code == 200)
    code, _ = ch_query("ALTER TABLE t_e2e DELETE WHERE x = 42")
    check("admin can delete data when locked", code == 200)

    # 5b) A user created WHILE locked is covered automatically (the quota is
    # assigned TO ALL EXCEPT the exclusions, not to an enumerated list).
    ch_query("CREATE USER IF NOT EXISTS newapp IDENTIFIED WITH no_password")
    ch_query("GRANT INSERT, SELECT ON default.* TO newapp")
    ch_query("INSERT INTO t_e2e VALUES ('2026-02-01', 7)",
             user="newapp", password="")  # possible shared-counter leak
    code, body = ch_query("INSERT INTO t_e2e VALUES ('2026-02-01', 8)",
                          user="newapp", password="")
    check("user created mid-lock is blocked from INSERT",
          code != 200 and "QUOTA_EXCEEDED" in body)
    code, _ = ch_query("SELECT count() FROM t_e2e", user="newapp", password="")
    check("user created mid-lock can still SELECT", code == 200)

    # 6) Quota marker present -> is_locked detects it.
    check("is_locked() detects lock", ClickHouseClient(cfg.clickhouse).is_locked())

    # 7) Restart mid-lock: new Guard derives LOCKED from the cluster.
    guard2 = Guard(cfg, ThanosClient(cfg.thanos),
                   ClickHouseClient(cfg.clickhouse), Metrics())
    usage["pct"] = 95
    guard2.tick()
    check("fresh guard derives LOCKED after restart",
          guard2.state == State.LOCKED)

    # 8) Free space: drop below threshold, 2 clears -> unlock.
    usage["pct"] = 80
    guard.tick()
    check("still LOCKED after 1 clear", guard.state == State.LOCKED)
    guard.tick()
    check("NORMAL after 2 clears", guard.state == State.NORMAL)

    # 9) Unlocked effects restored.
    code, _ = default_insert()
    check("default INSERT works again after unlock", code == 200)
    check("quota removed after unlock",
          not ClickHouseClient(cfg.clickhouse).is_locked())

    # Cleanup.
    ch_query("DROP USER IF EXISTS newapp")
    ch_query("DROP TABLE IF EXISTS t_e2e SYNC")
    ch_query("DROP TABLE IF EXISTS t_exempt SYNC")

    print(f"\n{'ALL PASSED' if check.failed == 0 else str(check.failed)+' FAILED'}")
    return 1 if check.failed else 0


if __name__ == "__main__":
    sys.exit(main())
