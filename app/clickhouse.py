"""ClickHouse client: lock/unlock actions over the HTTP interface.

Execution strategies:
  on_cluster  - one endpoint, statements suffixed with ON CLUSTER '<name>'
                (requires ZooKeeper/Keeper distributed DDL, standard for
                replicated clusters)
  per_node    - discover every replica from system.clusters and run the
                statement on each node's HTTP port directly
  single_node - only the configured endpoint (single-node clusters / tests)

All lock/unlock statements are idempotent (IF EXISTS / IF NOT EXISTS, and
SYSTEM STOP/START are safe to repeat), so the guard re-asserts the lock every
cycle - this also heals nodes that restarted and lost in-memory SYSTEM state.
"""

from __future__ import annotations

import logging

import requests

from .config import ClickHouseConfig

log = logging.getLogger("s3guard.clickhouse")


class ClickHouseError(Exception):
    pass


def _quote_ident(name: str) -> str:
    # Names are already restricted by config validation; backticks guard the
    # ones containing '-' or '.'.
    return "`" + name.replace("`", "``") + "`"


def _quote_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


class ClickHouseClient:
    def __init__(self, cfg: ClickHouseConfig):
        self._cfg = cfg
        self._session = requests.Session()
        self._session.headers["X-ClickHouse-User"] = cfg.username
        if cfg.password:
            self._session.headers["X-ClickHouse-Key"] = cfg.password
        self._verify = cfg.tls.requests_verify

    # ------------------------------------------------------------------ basics

    def _url(self, host: str | None = None) -> str:
        cfg = self._cfg
        return f"{cfg.protocol}://{host or cfg.host}:{cfg.port}/"

    def execute(self, sql: str, host: str | None = None) -> str:
        try:
            resp = self._session.post(
                self._url(host),
                data=sql.encode("utf-8"),
                timeout=self._cfg.timeout_seconds,
                verify=self._verify,
            )
        except requests.RequestException as exc:
            raise ClickHouseError(f"clickhouse request failed ({host or self._cfg.host}): {exc}") from exc
        if resp.status_code != 200:
            raise ClickHouseError(
                f"clickhouse HTTP {resp.status_code} ({host or self._cfg.host}) "
                f"for [{sql[:120]}]: {resp.text[:300]}"
            )
        return resp.text

    def ping(self) -> bool:
        try:
            return self.execute("SELECT 1").strip() == "1"
        except ClickHouseError:
            return False

    # -------------------------------------------------------------- targeting

    def _discover_hosts(self) -> list[str]:
        cluster = _quote_str(self._cfg.cluster_name)
        out = self.execute(
            "SELECT DISTINCT host_name FROM system.clusters "
            f"WHERE cluster = {cluster} FORMAT TSV"
        )
        hosts = [line.strip() for line in out.splitlines() if line.strip()]
        if not hosts:
            raise ClickHouseError(
                f"no hosts found in system.clusters for cluster "
                f"{self._cfg.cluster_name!r}"
            )
        return hosts

    def _run_everywhere(self, statement: str) -> None:
        """Run a statement according to the execution strategy."""
        strategy = self._cfg.execution_strategy
        if strategy == "on_cluster":
            cluster = _quote_str(self._cfg.cluster_name)
            self.execute(f"{statement} ON CLUSTER {cluster}")
        elif strategy == "per_node":
            errors = []
            for host in self._discover_hosts():
                try:
                    self.execute(statement, host=host)
                except ClickHouseError as exc:
                    errors.append(str(exc))
            if errors:
                raise ClickHouseError(
                    f"{len(errors)} node(s) failed for [{statement[:80]}]: "
                    + " | ".join(errors)
                )
        else:  # single_node
            self.execute(statement)

    # ------------------------------------------------------------ lock/unlock

    def _quota_statements(self, lock: bool) -> list[str]:
        """Block INSERTs only, via a quota - deletes and reads stay allowed.

        A quota with MAX query_inserts = 1 rejects INSERT queries while leaving
        SELECT, ALTER ... DELETE, DROP PARTITION, TRUNCATE and lightweight
        DELETE untouched, so locked users can free up S3 space themselves.
        Notes (verified against a live server):
          - a max of 0 means "unlimited" in ClickHouse, so 1 is the tightest
            usable limit; the check is post-increment, meaning ONE insert per
            node/user/interval slips through before blocking kicks in (it lands
            on hot storage - harmless for the S3-full scenario);
          - unlike settings profiles, quotas apply to already-open native
            sessions on their very next query;
          - CREATE ... IF NOT EXISTS never resets an existing quota's counters,
            so the per-cycle re-assert keeps the lock airtight.
        """
        cfg = self._cfg
        quota = _quote_ident(cfg.quota_name)
        if lock:
            users = ", ".join(_quote_ident(u) for u in cfg.locked_users)
            return [
                f"CREATE QUOTA IF NOT EXISTS {quota} "
                f"FOR INTERVAL 1 year MAX query_inserts = 1 TO {users}"
            ]
        return [f"DROP QUOTA IF EXISTS {quota}"]

    def _system_statements(self, lock: bool) -> list[str]:
        verb = "STOP" if lock else "START"
        actions = self._cfg.actions
        stmts = []
        if actions.stop_merges:
            stmts.append(f"SYSTEM {verb} MERGES")
        if actions.stop_ttl_merges:
            stmts.append(f"SYSTEM {verb} TTL MERGES")
        if actions.stop_moves:
            stmts.append(f"SYSTEM {verb} MOVES")
        return stmts

    def lock_statements(self) -> list[str]:
        stmts = self._system_statements(lock=True)
        if self._cfg.actions.block_inserts:
            stmts += self._quota_statements(lock=True)
        return stmts

    def unlock_statements(self) -> list[str]:
        stmts = []
        if self._cfg.actions.block_inserts:
            stmts += self._quota_statements(lock=False)
        stmts += self._system_statements(lock=False)
        return stmts

    def lock(self) -> None:
        for stmt in self.lock_statements():
            log.info("applying lock statement: %s", stmt)
            self._run_everywhere(stmt)
        if self._cfg.actions.kill_insert_queries:
            self._kill_inserts()

    def unlock(self) -> None:
        for stmt in self.unlock_statements():
            log.info("applying unlock statement: %s", stmt)
            self._run_everywhere(stmt)

    def _kill_inserts(self) -> None:
        users = ", ".join(_quote_str(u) for u in self._cfg.locked_users)
        stmt = (
            f"KILL QUERY WHERE user IN ({users}) AND query_kind = 'Insert' ASYNC"
        )
        log.info("killing running inserts: %s", stmt)
        try:
            self._run_everywhere(stmt)
        except ClickHouseError as exc:
            # Best effort - the quota already blocks new inserts.
            log.warning("kill_insert_queries failed (non-fatal): %s", exc)

    # ----------------------------------------------------------------- state

    def is_locked(self) -> bool:
        """Detect an existing lock via the insert-blocking quota.

        If block_inserts is disabled there is no persistent marker
        (SYSTEM STOP state is not queryable), so we conservatively report
        False and let the metric-driven loop converge.
        """
        if not self._cfg.actions.block_inserts:
            return False
        quota = _quote_str(self._cfg.quota_name)
        out = self.execute(
            "SELECT count() FROM system.quotas "
            f"WHERE name = {quota} FORMAT TSV"
        )
        return out.strip() != "0"
