"""Thanos / Prometheus HTTP API client (instant queries only)."""

from __future__ import annotations

import logging
import math

import requests

from .config import ThanosConfig

log = logging.getLogger("s3guard.thanos")


class ThanosError(Exception):
    """Thanos unreachable or returned an error."""


class MetricMissing(ThanosError):
    """Query succeeded but returned no usable sample."""


class ThanosClient:
    def __init__(self, cfg: ThanosConfig):
        self._cfg = cfg
        self._session = requests.Session()
        if cfg.api_key:
            value = f"{cfg.auth_scheme} {cfg.api_key}".strip()
            self._session.headers[cfg.auth_header] = value
        self._verify = cfg.tls.requests_verify

    def query_scalar(self, promql: str) -> float:
        """Run an instant query and return a single sample value."""
        url = self._cfg.url.rstrip("/") + "/api/v1/query"
        try:
            resp = self._session.get(
                url,
                params={"query": promql},
                timeout=self._cfg.timeout_seconds,
                verify=self._verify,
            )
        except requests.RequestException as exc:
            raise ThanosError(f"thanos request failed: {exc}") from exc

        if resp.status_code != 200:
            raise ThanosError(
                f"thanos returned HTTP {resp.status_code}: {resp.text[:300]}"
            )
        try:
            body = resp.json()
        except ValueError as exc:
            raise ThanosError(f"thanos returned invalid JSON: {exc}") from exc

        if body.get("status") != "success":
            raise ThanosError(f"thanos query error: {body.get('error', 'unknown')}")

        data = body.get("data", {})
        result_type = data.get("resultType")
        result = data.get("result", [])

        if result_type == "scalar":
            samples = [result] if result else []
        elif result_type == "vector":
            samples = result
        else:
            raise ThanosError(f"unsupported resultType {result_type!r}")

        if not samples:
            raise MetricMissing(f"query returned no data: {promql}")
        if result_type == "vector" and len(samples) > 1:
            labels = [s.get("metric", {}) for s in samples[:3]]
            raise MetricMissing(
                f"query returned {len(samples)} series (expected 1) - refine the "
                f"query or account selector: {promql} (first series: {labels})"
            )

        raw = samples[0]["value"][1] if result_type == "vector" else samples[0][1]
        try:
            value = float(raw)
        except (TypeError, ValueError) as exc:
            raise MetricMissing(f"non-numeric sample {raw!r} for: {promql}") from exc
        if math.isnan(value) or math.isinf(value):
            raise MetricMissing(f"sample is {raw} for: {promql}")
        return value

    def fetch_usage(self) -> tuple[float, float, float]:
        """Return (used, max, used_pct). Raises ThanosError / MetricMissing."""
        used = self.query_scalar(self._cfg.resolved_query_used())
        maximum = self.query_scalar(self._cfg.resolved_query_max())
        if maximum <= 0:
            raise MetricMissing(f"max quota metric is {maximum}, cannot compute ratio")
        pct = used / maximum * 100.0
        log.debug("usage: used=%s max=%s pct=%.2f", used, maximum, pct)
        return used, maximum, pct
