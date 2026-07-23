"""Thanos response parsing tests using a local mock HTTP server."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from app.config import ThanosConfig
from app.thanos import MetricMissing, ThanosClient, ThanosError


class MockThanos:
    """Controllable Prometheus-compatible /api/v1/query endpoint."""

    def __init__(self):
        self.responses = {}  # promql -> value | dict (raw body)
        self.auth_seen = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                from urllib.parse import parse_qs, urlparse
                outer.auth_seen = self.headers.get("Authorization")
                query = parse_qs(urlparse(self.path).query).get("query", [""])[0]
                spec = outer.responses.get(query, outer.responses.get("*"))
                if spec is None:
                    body = {"status": "success",
                            "data": {"resultType": "vector", "result": []}}
                elif isinstance(spec, dict):
                    body = spec
                else:
                    body = {"status": "success", "data": {
                        "resultType": "vector",
                        "result": [{"metric": {}, "value": [0, str(spec)]}]}}
                data = json.dumps(body).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()


@pytest.fixture
def mock_thanos():
    server = MockThanos()
    yield server
    server.close()


def make_client(mock, **kwargs):
    cfg = ThanosConfig(url=mock.url, account="acct", timeout_seconds=5, **kwargs)
    return ThanosClient(cfg)


def test_fetch_usage_computes_pct(mock_thanos):
    # Key the mock off the resolved defaults so changing the default PromQL
    # templates cannot silently break this test.
    cfg = ThanosConfig(url=mock_thanos.url, account="acct")
    mock_thanos.responses[cfg.resolved_query_used()] = 45e9
    mock_thanos.responses[cfg.resolved_query_max()] = 50e9
    used, maximum, pct = make_client(mock_thanos).fetch_usage()
    assert used == 45e9 and maximum == 50e9
    assert pct == pytest.approx(90.0)


def test_api_key_header(mock_thanos):
    client = make_client(mock_thanos, api_key="k123")
    mock_thanos.responses["*"] = 1
    client.query_scalar("up")
    assert mock_thanos.auth_seen == "Bearer k123"


def test_empty_result_raises_metric_missing(mock_thanos):
    with pytest.raises(MetricMissing, match="no data"):
        make_client(mock_thanos).query_scalar("nope")


def test_multiple_series_raises(mock_thanos):
    mock_thanos.responses["*"] = {
        "status": "success",
        "data": {"resultType": "vector", "result": [
            {"metric": {"a": "1"}, "value": [0, "1"]},
            {"metric": {"a": "2"}, "value": [0, "2"]}]}}
    with pytest.raises(MetricMissing, match="2 series"):
        make_client(mock_thanos).query_scalar("multi")


def test_nan_raises(mock_thanos):
    mock_thanos.responses["*"] = "NaN"
    with pytest.raises(MetricMissing):
        make_client(mock_thanos).query_scalar("q")


def test_zero_max_raises(mock_thanos):
    cfg = ThanosConfig(url=mock_thanos.url, account="acct")
    mock_thanos.responses[cfg.resolved_query_used()] = 10
    mock_thanos.responses[cfg.resolved_query_max()] = 0
    with pytest.raises(MetricMissing, match="max quota"):
        make_client(mock_thanos).fetch_usage()


def test_query_error_status(mock_thanos):
    mock_thanos.responses["*"] = {"status": "error", "error": "bad expr"}
    with pytest.raises(ThanosError, match="bad expr"):
        make_client(mock_thanos).query_scalar("q")


def test_unreachable_raises_thanos_error():
    cfg = ThanosConfig(url="http://127.0.0.1:1", account="a", timeout_seconds=1)
    with pytest.raises(ThanosError, match="request failed"):
        ThanosClient(cfg).query_scalar("up")
