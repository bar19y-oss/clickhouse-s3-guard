import pytest

from app.config import ConfigError, load

VALID = """
thanos:
  url: https://thanos.example:9091
  account: my-account
clickhouse:
  host: ch.example
  username: admin
  cluster_name: mycluster
"""


def write(tmp_path, content):
    p = tmp_path / "config.yaml"
    p.write_text(content)
    return str(p)


def test_valid_config_with_defaults(tmp_path):
    cfg = load(write(tmp_path, VALID))
    assert cfg.guard.threshold_pct == 90
    assert cfg.guard.unlock_threshold_pct == 90  # defaults to threshold
    assert cfg.clickhouse.excluded_users == ["admin", "operator"]
    assert cfg.clickhouse.execution_strategy == "on_cluster"
    assert "my-account" in cfg.thanos.resolved_query_used()
    assert cfg.thanos.resolved_query_max().startswith("ceph_accounts_max_quota")


def test_env_secrets(tmp_path, monkeypatch):
    monkeypatch.setenv("THANOS_API_KEY", "sekret")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "chpass")
    cfg = load(write(tmp_path, VALID))
    assert cfg.thanos.api_key == "sekret"
    assert cfg.clickhouse.password == "chpass"


def test_query_override_replaces_default(tmp_path):
    cfg = load(write(tmp_path, """
thanos:
  url: https://thanos.example:9091
  account: my-account
  query_used: 'sum(my_used_metric)'
  query_max: 'sum(my_max_metric)'
clickhouse:
  host: ch.example
  username: admin
  cluster_name: mycluster
"""))
    assert cfg.thanos.resolved_query_used() == "sum(my_used_metric)"


def test_missing_thanos_url(tmp_path):
    with pytest.raises(ConfigError, match="thanos.url"):
        load(write(tmp_path, "clickhouse:\n  host: x\n"))


def test_missing_account_and_queries(tmp_path):
    with pytest.raises(ConfigError, match="thanos.account"):
        load(write(tmp_path, """
thanos:
  url: http://x
clickhouse:
  host: x
  cluster_name: c
"""))


def test_unknown_key_rejected(tmp_path):
    with pytest.raises(ConfigError, match="unknown key"):
        load(write(tmp_path, VALID + "\nguard:\n  treshold_pct: 90\n"))


def test_bad_quota_name_rejected(tmp_path):
    with pytest.raises(ConfigError, match="quota_name"):
        load(write(tmp_path, VALID + "\n  quota_name: \"bad name; DROP\"\n"))


def test_bad_excluded_user_rejected(tmp_path):
    with pytest.raises(ConfigError, match="excluded_users"):
        load(write(tmp_path, VALID + "\n  excluded_users: [\"bad name; DROP\"]\n"))


def test_cluster_name_required_for_on_cluster(tmp_path):
    with pytest.raises(ConfigError, match="cluster_name"):
        load(write(tmp_path, """
thanos:
  url: http://x
  account: a
clickhouse:
  host: x
  username: admin
"""))


def test_single_node_needs_no_cluster(tmp_path):
    cfg = load(write(tmp_path, """
thanos:
  url: http://x
  account: a
clickhouse:
  host: x
  username: admin
  execution_strategy: single_node
"""))
    assert cfg.clickhouse.cluster_name == ""


def test_unlock_threshold_above_lock_threshold_rejected(tmp_path):
    with pytest.raises(ConfigError, match="unlock_threshold_pct"):
        load(write(tmp_path, VALID + """
guard:
  threshold_pct: 90
  unlock_threshold_pct: 95
"""))
