"""The simulator over HTTP: the receiver is a genuinely separate process."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest

from crashflow.errors import ExternalUnavailable, StaleFencingToken
from crashflow.extserver import ExternalHTTPServer, HttpExternalClient


@pytest.fixture
def http_server(ext_service):
    server = ExternalHTTPServer(ext_service)
    server.start()
    yield server
    server.stop()


@pytest.fixture
def http_client(http_server):
    return HttpExternalClient(http_server.url)


def test_round_trip(http_client, ext_service):
    result = http_client.call(
        idempotency_key="k", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 10},
    )
    assert result["duplicate"] is False
    assert result["balance"] == 10
    assert ext_service.effect_count("k") == 1


def test_duplicate_over_http_is_not_reapplied(http_client, ext_service):
    for token in (1, 2, 3):
        result = http_client.call(
            idempotency_key="k", fencing_token=token, operation="credit",
            params={"account": "alice", "amount": 10},
        )
    assert result["duplicate"] is True
    assert ext_service.audit()["effects"] == 1
    assert ext_service.audit()["ledger"] == {"alice": 10}


def test_stale_token_is_rejected_over_http(http_client):
    http_client.call(idempotency_key="k", fencing_token=5, operation="noop")
    with pytest.raises(StaleFencingToken) as excinfo:
        http_client.call(idempotency_key="k", fencing_token=2, operation="noop")
    assert excinfo.value.seen == 5


def test_unavailable_maps_to_a_retryable_error(http_client, ext_service):
    ext_service.set_fault("credit", "unavailable_before_apply", remaining=1)
    with pytest.raises(ExternalUnavailable):
        http_client.call(
            idempotency_key="k", fencing_token=1, operation="credit",
            params={"account": "alice", "amount": 10},
        )
    assert ext_service.effect_count("k") == 0


def test_lost_response_after_apply_is_retryable(http_client, ext_service):
    ext_service.set_fault("credit", "error_after_apply", remaining=1)
    with pytest.raises(ExternalUnavailable):
        http_client.call(
            idempotency_key="k", fencing_token=1, operation="credit",
            params={"account": "alice", "amount": 10},
        )
    retry = http_client.call(
        idempotency_key="k", fencing_token=2, operation="credit",
        params={"account": "alice", "amount": 10},
    )
    assert retry["duplicate"] is True
    assert ext_service.audit()["effects"] == 1


def test_bad_request_is_reported_as_value_error(http_client):
    with pytest.raises(ValueError):
        http_client.call(idempotency_key="k", fencing_token=1, operation="teleport")


def test_audit_endpoint(http_client, http_server):
    http_client.call(
        idempotency_key="k", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 7},
    )
    with urllib.request.urlopen(f"{http_server.url}/audit", timeout=10) as response:
        audit = json.loads(response.read())
    assert audit["effects"] == 1
    assert audit["ledger"] == {"alice": 7}


def test_unknown_path_returns_404(http_server):
    with pytest.raises(urllib.error.HTTPError) as excinfo:
        urllib.request.urlopen(f"{http_server.url}/nope", timeout=10)
    assert excinfo.value.code == 404


def test_transport_failure_is_retryable(http_server):
    client = HttpExternalClient(http_server.url, timeout=2.0)
    http_server.stop()
    with pytest.raises(ExternalUnavailable):
        client.call(idempotency_key="k", fencing_token=1, operation="noop")
