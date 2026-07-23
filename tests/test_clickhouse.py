"""SQL statement generation tests (no network)."""

from app.clickhouse import ClickHouseClient, _quote_ident, _quote_str
from app.config import ClickHouseActions, ClickHouseConfig


def make_client(**kwargs):
    defaults = dict(host="ch", cluster_name="mycluster", username="admin",
                    locked_users=["default", "app-user"])
    defaults.update(kwargs)
    return ClickHouseClient(ClickHouseConfig(**defaults))


def test_lock_statements_full():
    client = make_client()
    stmts = client.lock_statements()
    assert stmts == [
        "SYSTEM STOP MERGES",
        "SYSTEM STOP TTL MERGES",
        "SYSTEM STOP MOVES",
        "CREATE QUOTA IF NOT EXISTS `s3guard_block_inserts` "
        "FOR INTERVAL 1 year MAX query_inserts = 1 TO `default`, `app-user`",
    ]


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
