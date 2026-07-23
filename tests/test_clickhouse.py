"""SQL statement generation tests (no network)."""

from app.clickhouse import ClickHouseClient, _quote_ident, _quote_str
from app.config import ClickHouseActions, ClickHouseConfig


def make_client(**kwargs):
    defaults = dict(host="ch", cluster_name="mycluster", username="admin",
                    excluded_users=["admin", "operator"])
    defaults.update(kwargs)
    return ClickHouseClient(ClickHouseConfig(**defaults))


def test_lock_statements_full():
    client = make_client()
    stmts = client.lock_statements(excluded=["admin", "operator"])
    assert stmts == [
        "SYSTEM STOP MERGES",
        "SYSTEM STOP TTL MERGES",
        "SYSTEM STOP MOVES",
        "CREATE QUOTA IF NOT EXISTS `s3guard_block_inserts`{on_cluster} "
        "FOR INTERVAL 1 year MAX query_inserts = 1 TO ALL EXCEPT `admin`, `operator`",
        "ALTER QUOTA IF EXISTS `s3guard_block_inserts`{on_cluster} "
        "TO ALL EXCEPT `admin`, `operator`",
    ]


def test_effective_exclusions_filters_and_adds_guard_user(monkeypatch):
    """Nonexistent excluded users are dropped (ClickHouse rejects unknown
    names in TO clauses) and the guard's own user is always excluded."""
    client = make_client()  # username=admin, excluded=[admin, operator]
    monkeypatch.setattr(client, "execute",
                        lambda sql, host=None: "admin\ndefault\napp1\n")
    assert client.effective_exclusions() == ["admin"]


def test_effective_exclusions_never_empty(monkeypatch):
    import pytest
    from app.clickhouse import ClickHouseError
    client = make_client()
    monkeypatch.setattr(client, "execute", lambda sql, host=None: "")
    with pytest.raises(ClickHouseError, match="refusing to lock"):
        client.effective_exclusions()


def test_unlock_statements_drop_quota_first():
    client = make_client()
    stmts = client.unlock_statements()
    assert stmts[0] == "DROP QUOTA IF EXISTS `s3guard_block_inserts`"
    assert "SYSTEM START MERGES" in stmts
    assert "SYSTEM START TTL MERGES" in stmts
    assert "SYSTEM START MOVES" in stmts


def test_actions_toggle_statements():
    client = make_client(actions=ClickHouseActions(
        stop_merges=True, stop_ttl_merges=False, stop_moves=False,
        block_inserts=False))
    assert client.lock_statements() == ["SYSTEM STOP MERGES"]
    assert client.unlock_statements() == ["SYSTEM START MERGES"]


def test_quoting():
    assert _quote_ident("app-user") == "`app-user`"
    assert _quote_str("it's") == "'it\\'s'"


def test_on_cluster_suffix(monkeypatch):
    client = make_client(execution_strategy="on_cluster")
    executed = []
    monkeypatch.setattr(client, "execute",
                        lambda sql, host=None: executed.append((sql, host)) or "")
    client._run_everywhere("SYSTEM STOP MERGES")
    assert executed == [("SYSTEM STOP MERGES ON CLUSTER 'mycluster'", None)]


def test_per_node_hits_every_host(monkeypatch):
    client = make_client(execution_strategy="per_node")
    executed = []

    def fake_execute(sql, host=None):
        if "system.clusters" in sql:
            return "node-a\nnode-b\n"
        executed.append((sql, host))
        return ""

    monkeypatch.setattr(client, "execute", fake_execute)
    client._run_everywhere("SYSTEM STOP MERGES")
    assert executed == [("SYSTEM STOP MERGES", "node-a"),
                        ("SYSTEM STOP MERGES", "node-b")]


def test_single_node_no_suffix(monkeypatch):
    client = make_client(execution_strategy="single_node", cluster_name="")
    executed = []
    monkeypatch.setattr(client, "execute",
                        lambda sql, host=None: executed.append((sql, host)) or "")
    client._run_everywhere("SYSTEM STOP MERGES")
    assert executed == [("SYSTEM STOP MERGES", None)]


def test_exemption_statements_quoting_and_placement():
    client = make_client()
    stmts = client.exemption_statements(["system.query_log", "db.my-table"])
    assert stmts == [
        "SYSTEM START MERGES{on_cluster} `system`.`query_log`",
        "SYSTEM START TTL MERGES{on_cluster} `system`.`query_log`",
        "SYSTEM START MERGES{on_cluster} `db`.`my-table`",
        "SYSTEM START TTL MERGES{on_cluster} `db`.`my-table`",
    ]


def test_exemption_statements_respect_action_toggles():
    client = make_client(actions=ClickHouseActions(
        stop_merges=True, stop_ttl_merges=False))
    stmts = client.exemption_statements(["system.part_log"])
    assert stmts == ["SYSTEM START MERGES{on_cluster} `system`.`part_log`"]


def test_on_cluster_marker_placement(monkeypatch):
    """Per-table SYSTEM commands need ON CLUSTER after the verb, not appended."""
    client = make_client(execution_strategy="on_cluster")
    executed = []
    monkeypatch.setattr(client, "execute",
                        lambda sql, host=None: executed.append(sql) or "")
    client._run_everywhere("SYSTEM START MERGES{on_cluster} `system`.`query_log`")
    assert executed == [
        "SYSTEM START MERGES ON CLUSTER 'mycluster' `system`.`query_log`"]


def test_on_cluster_marker_stripped_single_node(monkeypatch):
    client = make_client(execution_strategy="single_node", cluster_name="")
    executed = []
    monkeypatch.setattr(client, "execute",
                        lambda sql, host=None: executed.append(sql) or "")
    client._run_everywhere("SYSTEM START MERGES{on_cluster} `system`.`query_log`")
    assert executed == ["SYSTEM START MERGES `system`.`query_log`"]


def test_kill_query_on_cluster_placement(monkeypatch):
    """KILL QUERY rejects a trailing ON CLUSTER - it must follow the verb.
    Kills every user's inserts except the exclusions."""
    client = make_client(execution_strategy="on_cluster")
    executed = []

    def fake_execute(sql, host=None):
        if "system.users" in sql:
            return "admin\ndefault\n"
        executed.append(sql)
        return ""

    monkeypatch.setattr(client, "execute", fake_execute)
    client._kill_inserts()
    assert executed == [
        "KILL QUERY ON CLUSTER 'mycluster' WHERE user NOT IN ('admin') "
        "AND query_kind = 'Insert' ASYNC"]


def test_exemption_tables_merges_discovery_and_config(monkeypatch):
    client = make_client(merge_exempt_tables=["db.extra", "system.query_log"])
    monkeypatch.setattr(client, "execute",
                        lambda sql, host=None: "system.query_log\nsystem.part_log\n")
    assert client.exemption_tables() == [
        "system.query_log", "system.part_log", "db.extra"]
