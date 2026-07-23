"""Configuration loading and validation for the S3 guard.

Config comes from a YAML file (mounted from a ConfigMap) plus environment
variables for secrets:
  THANOS_API_KEY        - Thanos API key (optional)
  CLICKHOUSE_PASSWORD   - ClickHouse admin password (optional)
  S3GUARD_CONFIG        - path to the config file (overridden by --config)
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field

import yaml

DEFAULT_CONFIG_PATH = "/etc/s3guard/config.yaml"

# ClickHouse identifiers we interpolate into SQL. Conservative on purpose.
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_\-.]*$")

DEFAULT_QUERY_USED = 'ceph_accounts_actual_used_quota{user_id="%(account)s", job=~"SDS-S3~.*"}'
DEFAULT_QUERY_MAX = 'ceph_accounts_max_quota{user_id="%(account)s", job=~"SDS-S3~.*"}'

EXECUTION_STRATEGIES = ("on_cluster", "per_node", "single_node")


class ConfigError(Exception):
    """Raised when the configuration is invalid."""


@dataclass
class TLSConfig:
    ca_file: str = ""
    insecure_skip_verify: bool = False

    @property
    def requests_verify(self):
        if self.insecure_skip_verify:
            return False
        return self.ca_file or True


@dataclass
class ThanosConfig:
    url: str = ""
    auth_header: str = "Authorization"
    auth_scheme: str = "Bearer"
    api_key: str = ""
    tls: TLSConfig = field(default_factory=TLSConfig)
    timeout_seconds: float = 10.0
    account: str = ""
    query_used: str = ""
    query_max: str = ""

    def resolved_query_used(self) -> str:
        if self.query_used:
            return self.query_used
        return DEFAULT_QUERY_USED % {"account": self.account}

    def resolved_query_max(self) -> str:
        if self.query_max:
            return self.query_max
        return DEFAULT_QUERY_MAX % {"account": self.account}


@dataclass
class ClickHouseActions:
    stop_merges: bool = True
    stop_ttl_merges: bool = True
    stop_moves: bool = True
    block_inserts: bool = True
    kill_insert_queries: bool = False
    # Keep merges running for system.*_log tables while locked. They receive
    # constant internal inserts; freezing their merges accumulates parts until
    # "too many parts" errors. They live on local disk, never on the S3 tier.
    exempt_system_logs: bool = True


@dataclass
class ClickHouseConfig:
    host: str = ""
    port: int = 8123
    protocol: str = "http"
    username: str = "default"
    password: str = ""
    cluster_name: str = ""
    execution_strategy: str = "on_cluster"
    locked_users: list = field(default_factory=lambda: ["default"])
    quota_name: str = "s3guard_block_inserts"
    # Extra db.table names to keep merging while locked (on top of the
    # system.*_log tables covered by actions.exempt_system_logs).
    merge_exempt_tables: list = field(default_factory=list)
    actions: ClickHouseActions = field(default_factory=ClickHouseActions)
    tls: TLSConfig = field(default_factory=TLSConfig)
    timeout_seconds: float = 30.0


@dataclass
class GuardSettings:
    threshold_pct: float = 90.0
    unlock_threshold_pct: float = 0.0  # 0 -> defaults to threshold_pct
    check_interval_seconds: float = 60.0
    checks_to_lock: int = 2
    checks_to_unlock: int = 3
    failure_checks_before_alert: int = 3
    dry_run: bool = False

    def __post_init__(self):
        if not self.unlock_threshold_pct:
            self.unlock_threshold_pct = self.threshold_pct


@dataclass
class MetricsConfig:
    port: int = 8080


@dataclass
class LogConfig:
    level: str = "INFO"
    format: str = "json"  # json | text


@dataclass
class Config:
    thanos: ThanosConfig = field(default_factory=ThanosConfig)
    clickhouse: ClickHouseConfig = field(default_factory=ClickHouseConfig)
    guard: GuardSettings = field(default_factory=GuardSettings)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)
    log: LogConfig = field(default_factory=LogConfig)


def _build(dc_cls, data, path):
    """Build a dataclass from a dict, rejecting unknown keys."""
    if data is None:
        data = {}
    if not isinstance(data, dict):
        raise ConfigError(f"'{path}' must be a mapping, got {type(data).__name__}")
    fields = {f.name: f for f in dc_cls.__dataclass_fields__.values()}
    unknown = set(data) - set(fields)
    if unknown:
        raise ConfigError(f"unknown key(s) under '{path}': {', '.join(sorted(unknown))}")
    nested = {"tls": TLSConfig, "actions": ClickHouseActions}
    kwargs = {}
    for name, value in data.items():
        if name in nested:
            kwargs[name] = _build(nested[name], value, f"{path}.{name}")
        else:
            kwargs[name] = value
    return dc_cls(**kwargs)


def _validate_identifier(value: str, what: str) -> None:
    if not _IDENTIFIER_RE.match(value or ""):
        raise ConfigError(
            f"{what} {value!r} is not a valid identifier "
            f"(allowed: letters, digits, '_', '-', '.')"
        )


def validate(cfg: Config) -> None:
    if not cfg.thanos.url:
        raise ConfigError("thanos.url is required")
    if not cfg.thanos.account and not (cfg.thanos.query_used and cfg.thanos.query_max):
        raise ConfigError(
            "either thanos.account or both thanos.query_used and thanos.query_max "
            "must be set"
        )
    if not cfg.clickhouse.host:
        raise ConfigError("clickhouse.host is required")
    if cfg.clickhouse.protocol not in ("http", "https"):
        raise ConfigError("clickhouse.protocol must be 'http' or 'https'")
    if cfg.clickhouse.execution_strategy not in EXECUTION_STRATEGIES:
        raise ConfigError(
            f"clickhouse.execution_strategy must be one of {EXECUTION_STRATEGIES}"
        )
    if cfg.clickhouse.execution_strategy in ("on_cluster", "per_node") and not cfg.clickhouse.cluster_name:
        raise ConfigError(
            "clickhouse.cluster_name is required for execution_strategy "
            f"'{cfg.clickhouse.execution_strategy}'"
        )
    if cfg.clickhouse.cluster_name:
        _validate_identifier(cfg.clickhouse.cluster_name, "clickhouse.cluster_name")
    _validate_identifier(cfg.clickhouse.quota_name, "clickhouse.quota_name")
    if cfg.clickhouse.actions.block_inserts and not cfg.clickhouse.locked_users:
        raise ConfigError("clickhouse.locked_users must not be empty when block_inserts is on")
    for user in cfg.clickhouse.locked_users:
        _validate_identifier(user, "clickhouse.locked_users entry")
    for table in cfg.clickhouse.merge_exempt_tables:
        _validate_identifier(table, "clickhouse.merge_exempt_tables entry")
    if cfg.clickhouse.username in cfg.clickhouse.locked_users:
        raise ConfigError(
            f"the guard's own user {cfg.clickhouse.username!r} must not be in "
            "clickhouse.locked_users (it would lock itself out)"
        )
    if not 0 < cfg.guard.threshold_pct <= 100:
        raise ConfigError("guard.threshold_pct must be in (0, 100]")
    if not 0 < cfg.guard.unlock_threshold_pct <= cfg.guard.threshold_pct:
        raise ConfigError(
            "guard.unlock_threshold_pct must be in (0, threshold_pct]"
        )
    if cfg.guard.check_interval_seconds < 1:
        raise ConfigError("guard.check_interval_seconds must be >= 1")
    for name in ("checks_to_lock", "checks_to_unlock", "failure_checks_before_alert"):
        if getattr(cfg.guard, name) < 1:
            raise ConfigError(f"guard.{name} must be >= 1")
    if cfg.log.format not in ("json", "text"):
        raise ConfigError("log.format must be 'json' or 'text'")


def load(path: str | None = None) -> Config:
    path = path or os.environ.get("S3GUARD_CONFIG", DEFAULT_CONFIG_PATH)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
    except FileNotFoundError:
        raise ConfigError(f"config file not found: {path}")
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}")
    if not isinstance(raw, dict):
        raise ConfigError(f"top level of {path} must be a mapping")

    unknown = set(raw) - {"thanos", "clickhouse", "guard", "metrics", "log"}
    if unknown:
        raise ConfigError(f"unknown top-level key(s): {', '.join(sorted(unknown))}")

    cfg = Config(
        thanos=_build(ThanosConfig, raw.get("thanos"), "thanos"),
        clickhouse=_build(ClickHouseConfig, raw.get("clickhouse"), "clickhouse"),
        guard=_build(GuardSettings, raw.get("guard"), "guard"),
        metrics=_build(MetricsConfig, raw.get("metrics"), "metrics"),
        log=_build(LogConfig, raw.get("log"), "log"),
    )

    # Secrets come from the environment, never from the config file.
    cfg.thanos.api_key = os.environ.get("THANOS_API_KEY", cfg.thanos.api_key)
    cfg.clickhouse.password = os.environ.get(
        "CLICKHOUSE_PASSWORD", cfg.clickhouse.password
    )

    validate(cfg)
    return cfg
