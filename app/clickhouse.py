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

# Marker for where an ON CLUSTER clause belongs inside a statement. ClickHouse
# only accepts a trailing clause for some statement kinds (verified live):
# per-table SYSTEM commands and KILL QUERY require it right after the verb.
# Statements without the marker get the clause appended.
ONC = "{on_cluster}"

# System log tables (query_log, part_log, text_log, metric_log, ...) receive a
# constant stream of internal inserts. With merges globally stopped they pile
# up parts until "too many parts" errors destabilize the server, so the guard
# re-enables merges for them while locked - they live on local disk, never on
# the guarded S3 tier.
SYSTEM_LOG_TABLES_QUERY = (
    "SELECT database || '.' || name FROM system.tables "
    "WHERE database = 'system' AND name LIKE '%_log' "
    "AND engine LIKE '%MergeTree' ORDER BY name FORMAT TSV"
)


class ClickHouseError(Exception):
    pass


def _quote_ident(name: str) -> str:
    # Names are already restricted by config validation; backticks guard the
    # ones containing '-' or '.'.
    return "`" + name.replace("`", "``") + "`"


def _quote_table(name: str) -> str:
    """Quote a possibly database-qualified table name (db.table)."""
    return ".".join(_quote_ident(part) for part in name.split(".", 1))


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

    def _render(self, statement: str, with_cluster: bool) -> str:
        """Resolve the ON CLUSTER marker (or append the clause) for a statement."""
        if with_cluster:
            clause = f" ON CLUSTER {_quote_str(self._cfg.cluster_name)}"
            if ONC in statement:
                return statement.replace(ONC, clause)
            return statement + clause
        return statement.replace(ONC, "")

    def _run_everywhere(self, statement: str) -> None:
        """Run a statement according to the execution strategy."""
        strategy = self._cfg.execution_strategy
        if strategy == "on_cluster":
            self.execute(self._render(statement, with_cluster=True))
        elif strategy == "per_node":
            sql = self._render(statement, with_cluster=False)
            errors = []
            for host in self._discover_hosts():
                try:
                    self.execute(sql, host=host)
                except ClickHouseError as exc:
                    errors.append(str(exc))
            if errors:
                raise ClickHouseError(
                    f"{len(errors)} node(s) failed for [{sql[:80]}]: "
                    + " | ".join(errors)
                )
        else:  # single_node
            self.execute(self._render(statement, with_cluster=False))

    # ------------------------------------------------------------ lock/unlock

    def _existing_users(self) -> list[str]:
        out = self.execute("SELECT name FROM system.users ORDER BY name FORMAT TSV")
        return [line.strip() for line in out.splitlines() if line.strip()]

    def effective_exclusions(self) -> list[str]:
        """Users spared from the lock: config list + the guard's own user.

        Filtered against system.users because ClickHouse aborts the whole
        CREATE/ALTER QUOTA statement with UNKNOWN_ROLE if any name in the TO
        clause doesn't exist (verified live) - the config may legitimately
        list users that only exist on some clusters.
        """
        existing = set(self._existing_users())
        wanted = list(self._cfg.excluded_users) + [self._cfg.username]
        result, seen = [], set()
        for user in wanted:
            if user in existing and user not in seen:
                result.append(user)
                seen.add(user)
        if not result:
            # The guard's own user always exists (we're connected as it), so
            # this can only mean discovery returned garbage. Never emit
            # TO ALL with no exceptions - it would lock the guard out too.
            raise ClickHouseError(
                "refusing to lock: no valid excluded users found "
                f"(wanted {wanted}, existing {sorted(existing)})"
            )
        return result

    def _quota_statements(self, lock: bool, excluded: list[str] | None = None) -> list[str]:
        """Block INSERTs for every user except the exclusions - via a quota.

        A quota with MAX query_inserts = 1 rejects INSERT queries while leaving
        SELECT, ALTER ... DELETE, DROP PARTITION, TRUNCATE and lightweight
        DELETE untouched, so locked users can free up S3 space themselves.
        Assigned TO ALL EXCEPT <exclusions>, so users created while the lock
        is active are covered automatically.
        Notes (verified against a live server, 24.8 and 26.3):
          - a max of 0 means "unlimited" in ClickHouse, so 1 is the tightest
            usable limit; the check is post-increment and the default quota
            key is shared, meaning ONE insert per node/interval slips through
            before blocking kicks in (it lands on hot storage - harmless for
            the S3-full scenario);
          - unlike settings profiles, quotas apply to already-open native
            sessions on their very next query;
          - CREATE ... IF NOT EXISTS never resets an existing quota's
            counters, and neither does ALTER QUOTA ... TO, so the per-cycle
            re-assert (which also converges exclusion-list changes) keeps the
            lock airtight.
        """
        quota = _quote_ident(self._cfg.quota_name)
        if lock:
            exc = ", ".join(_quote_ident(u) for u in (excluded or []))
            return [
                f"CREATE QUOTA IF NOT EXISTS {quota}{ONC} "
                f"FOR INTERVAL 1 year MAX query_inserts = 1 TO ALL EXCEPT {exc}",
                f"ALTER QUOTA IF EXISTS {quota}{ONC} TO ALL EXCEPT {exc}",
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

    def lock_statements(self, excluded: list[str] | None = None) -> list[str]:
        """Statements that apply the lock.

        `excluded` is the exclusion list for the insert-blocking quota; when
        omitted it is discovered live (queries system.users).
        """
        stmts = self._system_statements(lock=True)
        if self._cfg.actions.block_inserts:
            if excluded is None:
                excluded = self.effective_exclusions()
            stmts += self._quota_statements(lock=True, excluded=excluded)
        return stmts

    # ---------------------------------------------------- merge exemptions

    def exemption_tables(self) -> list[str]:
        """Tables that must keep merging while the cluster is locked."""
        tables: list[str] = []
        if self._cfg.actions.exempt_system_logs:
            out = self.execute(SYSTEM_LOG_TABLES_QUERY)
            tables += [line.strip() for line in out.splitlines() if line.strip()]
        for name in self._cfg.merge_exempt_tables:
            if name not in tables:
                tables.append(name)
        return tables

    def exemption_statements(self, tables: list[str]) -> list[str]:
        """Per-table SYSTEM START overrides, applied after the global stops.

        Verified live: a per-table SYSTEM START MERGES re-enables merges for
        that table even while the global SYSTEM STOP MERGES is in effect.
        Moves stay stopped for every table - only merges/TTL merges are
        exempted, and exempt tables live on local disk, not the S3 tier.
        """
        actions = self._cfg.actions
        stmts = []
        for table in tables:
            qt = _quote_table(table)
            if actions.stop_merges:
                stmts.append(f"SYSTEM START MERGES{ONC} {qt}")
            if actions.stop_ttl_merges:
                stmts.append(f"SYSTEM START TTL MERGES{ONC} {qt}")
        return stmts

    def _apply_exemptions(self) -> None:
        # Best effort: the lock's protective function must never fail because
        # the exemptions did. The per-cycle re-assert retries anyway.
        try:
            stmts = self.exemption_statements(self.exemption_tables())
        except ClickHouseError as exc:
            log.warning("merge-exemption discovery failed (will retry next "
                        "cycle): %s", exc)
            return
        for stmt in stmts:
            try:
                log.info("applying merge exemption: %s", stmt)
                self._run_everywhere(stmt)
            except ClickHouseError as exc:
                log.warning("merge exemption failed (non-fatal): %s", exc)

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
        self._apply_exemptions()
        if self._cfg.actions.kill_insert_queries:
            self._kill_inserts()

    def unlock(self) -> None:
        for stmt in self.unlock_statements():
            log.info("applying unlock statement: %s", stmt)
            self._run_everywhere(stmt)

    def _kill_inserts(self) -> None:
        try:
            excluded = self.effective_exclusions()
        except ClickHouseError as exc:
            log.warning("kill_insert_queries skipped (non-fatal): %s", exc)
            return
        users = ", ".join(_quote_str(u) for u in excluded)
        # KILL QUERY only accepts ON CLUSTER right after the verb, never at
        # the end (a trailing clause is a syntax error - verified live).
        stmt = (
            f"KILL QUERY{ONC} WHERE user NOT IN ({users}) "
            "AND query_kind = 'Insert' ASYNC"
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
