"""Shared pytest fixtures."""

from __future__ import annotations

import pytest

from crashflow.clock import ManualClock
from crashflow.db import Database
from crashflow.external import DirectExternalClient, ExternalService
from crashflow.handlers import HandlerRegistry, default_registry
from crashflow.retry import RetryPolicy
from crashflow.store import TaskStore


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "crashflow.db"


@pytest.fixture
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture
def db(db_path) -> Database:
    database = Database(db_path, busy_timeout_ms=5_000)
    database.initialize()
    yield database
    database.close()


@pytest.fixture
def store(db, clock) -> TaskStore:
    return TaskStore(
        db,
        clock=clock,
        aging_ms=1_000,
        default_lease_ms=10_000,
        retry_policy=RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.0),
    )


@pytest.fixture
def live_store(db) -> TaskStore:
    """A store on the real clock, for tests that run a threaded worker."""
    return TaskStore(
        db,
        aging_ms=1_000,
        default_lease_ms=10_000,
        retry_policy=RetryPolicy(base_ms=20, max_ms=200, jitter=0.0),
    )


@pytest.fixture
def registry() -> HandlerRegistry:
    return default_registry()


@pytest.fixture
def ext_path(tmp_path):
    return tmp_path / "external.db"


@pytest.fixture
def ext_service(ext_path) -> ExternalService:
    service = ExternalService(ext_path, busy_timeout_ms=5_000)
    yield service
    service.close()


@pytest.fixture
def ext_client(ext_service) -> DirectExternalClient:
    return DirectExternalClient(ext_service)
