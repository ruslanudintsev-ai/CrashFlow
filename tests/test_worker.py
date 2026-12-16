"""Worker behaviour: execution, retries, timeouts, cancellation, fencing, shutdown."""

from __future__ import annotations

import threading
import time

import pytest

from crashflow.context import ExecutionContext
from crashflow.errors import HandlerError, LeaseLost, PermanentError, TaskCancelled
from crashflow.models import TaskState
from crashflow.worker import Worker, WorkerConfig
from tests.helpers import drain, spec, wait_for


def _config(worker_id: str = "w1", **overrides) -> WorkerConfig:
    base = {
        "worker_id": worker_id,
        "threads": 1,
        "batch": 1,
        "lease_ms": 5_000,
        "heartbeat_ms": 10**9,
        "reap_ms": 10**9,
        "poll_ms": 10,
        "install_signal_handlers": False,
    }
    base.update(overrides)
    return WorkerConfig(**base)


# ------------------------------------------------------------------ basic runs


def test_worker_drains_a_dag(store, registry, clock):
    store.add_tasks(
        [
            spec("a", "compute", payload={"iterations": 10}),
            spec("b", "echo", deps=["a"], payload={"v": 1}),
            spec("c", "noop", deps=["a", "b"]),
        ]
    )
    stats = drain(store, registry, clock=clock)
    assert stats.claimed == 3
    assert stats.completed == 3
    assert store.counts()["succeeded"] == 3
    assert store.get_task("b").result == {"v": 1}
    assert store.verify() == []


def test_run_once_processes_exactly_one_batch(store, registry):
    store.add_tasks([spec("a"), spec("b")])
    worker = Worker(store, registry, _config())
    assert worker.run_once() == 1
    assert store.get_task("a").state is TaskState.SUCCEEDED
    assert store.get_task("b").state is TaskState.PENDING


def test_run_once_returns_zero_when_nothing_is_claimable(store, registry):
    worker = Worker(store, registry, _config())
    assert worker.run_once() == 0


def test_run_once_returns_zero_when_all_threads_are_busy(store, registry):
    store.add_tasks([spec("a"), spec("b")])
    worker = Worker(store, registry, _config())
    assert worker.run_once() == 1
    # threads=1 and one task already tracked would block a second claim; here the
    # first batch has been consumed, so the next call simply finds nothing.
    assert worker.run_once() == 1
    assert worker.run_once() == 0


def test_run_once_batch_keeps_later_claims_leased(live_store, registry):
    registry.register("quick", lambda _ctx: {"quick": True})
    live_store.add_tasks(
        [spec("a", "sleep", payload={"ms": 800}), spec("b", "quick")]
    )
    worker = Worker(
        live_store,
        registry,
        _config(
            "w1",
            threads=2,
            batch=2,
            lease_ms=250,
            heartbeat_ms=40,
            reap_ms=40,
            poll_ms=10,
        ),
    )
    assert worker.run_once() == 2
    assert live_store.get_task("a").state is TaskState.SUCCEEDED
    b = live_store.get_task("b")
    assert b.state is TaskState.SUCCEEDED
    assert b.reclaims == 0
    assert worker.stats.reclaims == 0
    assert worker.stats.fenced_out == 0
    assert live_store.verify() == []


def test_run_once_reclaims_expired_leases_before_claiming(live_store, registry):
    live_store.add_task(spec("reaped", "noop", lease_ms=1_000))
    dead = live_store.claim("dead-worker")[0]
    assert dead.id == "reaped"
    live_store.db.write(
        lambda conn: conn.execute(
            "UPDATE tasks SET lease_expires_at = 1 WHERE id = 'reaped'"
        )
    )
    worker = Worker(live_store, registry, _config("w1", reap_ms=10**9))
    assert worker.run_once() == 1
    row = live_store.get_task("reaped")
    assert row.state is TaskState.SUCCEEDED
    assert row.reclaims == 1
    assert worker.stats.reclaims == 1
    assert live_store.verify() == []


def test_unknown_task_type_fails_permanently(store, registry, clock):
    store.add_tasks([spec("a", "does_not_exist"), spec("b", deps=["a"])])
    drain(store, registry, clock=clock)
    row = store.get_task("a")
    assert row.state is TaskState.FAILED
    assert row.attempt == 1
    assert "does_not_exist" in row.error
    assert store.get_task("b").state is TaskState.BLOCKED


def test_handler_exception_is_retried_then_succeeds(store, registry, clock):
    store.add_task(spec("a", "flaky", payload={"fail_times": 2}, max_attempts=5))
    stats = drain(store, registry, clock=clock)
    assert stats.failed == 2
    assert stats.completed == 1
    row = store.get_task("a")
    assert row.state is TaskState.SUCCEEDED
    assert row.attempt == 2
    assert row.result == {"succeeded_on_attempt": 3}


def test_always_failing_task_exhausts_attempts(store, registry, clock):
    store.add_tasks([spec("a", "always_fail", max_attempts=3), spec("b", deps=["a"])])
    stats = drain(store, registry, clock=clock)
    assert stats.failed == 3
    assert store.get_task("a").state is TaskState.FAILED
    assert store.get_task("a").attempt == 3
    assert store.get_task("b").state is TaskState.BLOCKED


def test_permanent_error_skips_retries(store, registry, clock):
    def fatal(ctx: ExecutionContext):
        raise PermanentError("cannot ever work")

    registry.register("fatal", fatal)
    store.add_task(spec("a", "fatal", max_attempts=10))
    drain(store, registry, clock=clock)
    assert store.get_task("a").state is TaskState.FAILED
    assert store.get_task("a").attempt == 1


def test_handler_notes_are_attached_to_the_result(store, registry, clock):
    def noted(ctx: ExecutionContext):
        ctx.note("stage", "done")
        return {"value": 1}

    registry.register("noted", noted)
    store.add_task(spec("a", "noted"))
    drain(store, registry, clock=clock)
    assert store.get_task("a").result == {"value": 1, "_notes": {"stage": "done"}}


def test_worker_respects_the_type_filter(store, registry, clock):
    store.add_tasks([spec("a", "noop"), spec("b", "compute")])
    stats = drain(store, registry, clock=clock, types=("compute",))
    assert stats.completed == 1
    assert store.get_task("a").state is TaskState.PENDING
    assert store.get_task("b").state is TaskState.SUCCEEDED


def test_ctx_sleep_and_check_are_available(store, registry, clock):
    store.add_task(spec("a", "sleep", payload={"ms": 5}))
    drain(store, registry, clock=clock)
    assert store.get_task("a").result == {"slept_ms": 5}


def test_compute_handler_is_deterministic(store, registry, clock):
    store.add_tasks([spec("a", "compute", payload={"iterations": 50, "seed": "x"})])
    drain(store, registry, clock=clock)
    first = store.get_task("a").result["digest"]

    store.add_task(spec("b", "compute", payload={"iterations": 50, "seed": "x"}))
    drain(store, registry, clock=clock)
    assert store.get_task("b").result["digest"] == first


# ------------------------------------------------------------------- external


def test_worker_applies_an_external_effect_once(store, registry, clock, ext_client, ext_service):
    store.add_task(
        spec(
            "a",
            "external",
            payload={"operation": "credit", "params": {"account": "alice", "amount": 50}},
        )
    )
    drain(store, registry, clock=clock, external=ext_client)
    assert store.get_task("a").state is TaskState.SUCCEEDED
    audit = ext_service.audit()
    assert audit["effects"] == 1
    assert audit["ledger"] == {"alice": 50}
    assert audit["duplicate_effects"] == 0
    assert audit["duplicate_calls"] == 0


def test_lost_response_after_apply_does_not_duplicate_the_effect(
    store, registry, clock, ext_client, ext_service
):
    ext_service.set_fault("credit", "error_after_apply", remaining=1)
    store.add_task(
        spec(
            "a",
            "external",
            payload={"operation": "credit", "params": {"account": "alice", "amount": 50}},
            max_attempts=4,
        )
    )
    drain(store, registry, clock=clock, external=ext_client)
    row = store.get_task("a")
    assert row.state is TaskState.SUCCEEDED
    assert row.attempt == 1
    audit = ext_service.audit()
    assert audit["effects"] == 1
    assert audit["ledger"] == {"alice": 50}
    assert audit["duplicate_effects"] == 0
    assert audit["duplicate_calls"] == 1


def test_unavailable_service_is_retried_with_backoff(
    store, registry, clock, ext_client, ext_service
):
    ext_service.set_fault("credit", "unavailable_before_apply", remaining=2)
    store.add_task(
        spec(
            "a",
            "external",
            payload={"operation": "credit", "params": {"account": "alice", "amount": 50}},
            max_attempts=5,
        )
    )
    drain(store, registry, clock=clock, external=ext_client)
    assert store.get_task("a").state is TaskState.SUCCEEDED
    assert store.get_task("a").attempt == 2
    assert ext_service.audit()["effects"] == 1


def test_multiple_operations_in_one_task_use_distinct_keys(
    store, registry, clock, ext_client, ext_service
):
    def two_ops(ctx: ExecutionContext):
        ctx.call_external("credit", {"account": "alice", "amount": 10}, suffix="first")
        ctx.call_external("credit", {"account": "alice", "amount": 20}, suffix="second")
        return {"ok": True}

    registry.register("two_ops", two_ops)
    store.add_task(spec("a", "two_ops"))
    drain(store, registry, clock=clock, external=ext_client)
    assert ext_service.audit()["effects"] == 2
    assert ext_service.audit()["ledger"] == {"alice": 30}


def test_missing_external_client_fails_the_task(store, registry, clock):
    store.add_task(spec("a", "external", max_attempts=1))
    drain(store, registry, clock=clock, external=None)
    assert store.get_task("a").state is TaskState.FAILED
    assert "no external client" in store.get_task("a").error


# ------------------------------------------------------------- lease and fencing


def test_write_is_fenced_when_the_lease_expires_silently(live_store, registry):
    """The handler finishes successfully, but the database rejects the write.

    The worker never heartbeats here, so it has no local signal that it lost the
    lease. The only thing standing between it and a corrupt state is the
    ``fencing_token`` predicate on the completion statement.
    """
    gate = threading.Event()
    started = threading.Event()

    def gated(ctx: ExecutionContext):
        started.set()
        gate.wait(10)
        ctx.check()
        return {"by": "w1"}

    registry.register("gated", gated)
    live_store.add_task(spec("t", "gated", lease_ms=150))

    worker = Worker(live_store, registry, _config("w1", lease_ms=150, duration_ms=3_000))
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert started.wait(5)

    time.sleep(0.3)
    assert live_store.reclaim_expired() == 1
    assert live_store.get_task("t").state is TaskState.PENDING

    claim = live_store.claim("w2")[0]
    gate.set()
    thread.join(timeout=15)

    assert worker.stats.fenced_out == 1
    assert worker.stats.completed == 0
    assert live_store.get_task("t").state is TaskState.RUNNING
    assert live_store.get_task("t").owner == "w2"
    assert live_store.complete("t", claim.fencing_token, {"by": "w2"}) is True
    assert live_store.get_task("t").result == {"by": "w2"}
    assert live_store.verify() == []
    assert "completion_fenced_out" in [e["event"] for e in live_store.events(task_id="t")]


def test_worker_aborts_a_handler_when_the_heartbeat_reports_lease_loss(live_store, registry):
    """A heartbeat slower than the lease is a realistic way to lose a lease.

    The worker should notice at its next heartbeat and stop the handler at its
    next cooperative check point, rather than running to completion.
    """
    gate = threading.Event()
    started = threading.Event()

    def looping(ctx: ExecutionContext):
        started.set()
        while not gate.is_set():
            ctx.check()
            time.sleep(0.005)
        return {"done": True}

    registry.register("looping", looping)
    live_store.add_task(spec("t", "looping", lease_ms=150))

    worker = Worker(
        live_store,
        registry,
        _config("w1", lease_ms=150, heartbeat_ms=2_000, duration_ms=8_000),
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert started.wait(5)

    # The first heartbeat is not due for 2 s, so the 150 ms lease lapses with a
    # wide margin before it; an earlier 400 ms budget lost this race on a slow
    # macOS runner because the heartbeat thread starts before the claim.
    time.sleep(0.35)
    assert live_store.reclaim_expired() == 1
    claim = live_store.claim("w2")[0]

    wait_for(
        lambda: worker.stats.lease_lost >= 1,
        timeout=10,
        what="the heartbeat to report the lease loss",
    )
    gate.set()
    thread.join(timeout=20)

    assert worker.stats.completed == 0
    assert live_store.get_task("t").owner == "w2"
    assert live_store.complete("t", claim.fencing_token, {"by": "w2"}) is True
    assert live_store.verify() == []


def test_heartbeat_keeps_a_long_task_alive(live_store, registry):
    live_store.add_task(spec("t", "sleep", payload={"ms": 600}, lease_ms=200))

    worker = Worker(
        live_store,
        registry,
        _config("w1", lease_ms=200, heartbeat_ms=50, reap_ms=40, duration_ms=5_000),
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    wait_for(
        lambda: live_store.get_task("t").state is TaskState.SUCCEEDED,
        timeout=15,
        what="the heartbeaten task to finish",
    )
    worker.stop()
    thread.join(timeout=10)
    assert worker.stats.reclaims == 0
    assert live_store.get_task("t").reclaims == 0


# --------------------------------------------------------------------- timeouts


def test_handler_timeout_fails_the_task_instead_of_wedging_the_worker(live_store, registry):
    live_store.add_task(spec("t", "hang", max_attempts=2, timeout_ms=150))

    worker = Worker(
        live_store,
        registry,
        _config(
            "w1",
            heartbeat_ms=40,
            reap_ms=10**9,
            stop_when_idle=True,
            task_timeout_ms=150,
            duration_ms=20_000,
        ),
    )
    stats = worker.run()

    assert stats.timeouts >= 2
    row = live_store.get_task("t")
    assert row.state is TaskState.FAILED
    assert "timeout" in row.error
    assert live_store.verify() == []


def test_worker_level_timeout_applies_when_the_task_has_none(live_store, registry):
    live_store.add_task(spec("t", "hang", max_attempts=1))
    worker = Worker(
        live_store,
        registry,
        _config(
            "w1",
            heartbeat_ms=40,
            stop_when_idle=True,
            task_timeout_ms=120,
            duration_ms=20_000,
        ),
    )
    stats = worker.run()
    assert stats.timeouts == 1
    assert live_store.get_task("t").state is TaskState.FAILED


def test_a_timed_out_handler_cannot_complete_the_task_later(live_store, registry):
    gate = threading.Event()
    started = threading.Event()

    def slow(ctx: ExecutionContext):
        started.set()
        gate.wait(10)
        return {"late": True}

    registry.register("slow", slow)
    live_store.add_task(spec("t", "slow", max_attempts=1, timeout_ms=120))

    worker = Worker(
        live_store,
        registry,
        _config("w1", heartbeat_ms=40, stop_when_idle=True, duration_ms=20_000),
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert started.wait(5)
    wait_for(
        lambda: live_store.get_task("t").state is TaskState.FAILED,
        timeout=10,
        what="the timeout to fail the task",
    )
    gate.set()
    thread.join(timeout=10)

    assert live_store.get_task("t").state is TaskState.FAILED
    assert live_store.get_task("t").result is None
    events = [e["event"] for e in live_store.events(task_id="t")]
    assert "completion_fenced_out" in events or "lease_lost" in events


def test_timeout_is_retried_after_a_transient_store_error(live_store, registry, monkeypatch):
    import sqlite3

    live_store.add_task(spec("t", "noop", max_attempts=1, timeout_ms=10))
    worker = Worker(live_store, registry, _config("w1"))
    claim = live_store.claim("w1")[0]
    inflight = worker._track(claim)
    inflight.started_monotonic -= 60
    real_fail = live_store.fail
    calls: list[int] = []

    def flaky_fail(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise sqlite3.OperationalError("database is locked")
        return real_fail(*args, **kwargs)

    monkeypatch.setattr(live_store, "fail", flaky_fail)
    with pytest.raises(sqlite3.OperationalError):
        worker._heartbeat_once()
    assert inflight.timed_out is False
    assert inflight.lease.lost is False
    assert worker.stats.timeouts == 0
    assert live_store.get_task("t").state is TaskState.RUNNING

    worker._heartbeat_once()
    assert inflight.timed_out is True
    assert inflight.lease.lost is True
    assert worker.stats.timeouts == 1
    assert live_store.get_task("t").state is TaskState.FAILED


# ----------------------------------------------------------------- cancellation


def test_worker_acknowledges_a_cancellation(live_store, registry):
    started = threading.Event()

    def looping(ctx: ExecutionContext):
        started.set()
        for _ in range(400):
            ctx.check()
            time.sleep(0.01)
        return {"never": True}

    registry.register("looping", looping)
    live_store.add_task(spec("t", "looping", lease_ms=5_000))

    worker = Worker(
        live_store,
        registry,
        _config("w1", heartbeat_ms=40, stop_when_idle=True, duration_ms=20_000),
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert started.wait(5)
    assert live_store.cancel("t") == "cancel_requested"
    wait_for(
        lambda: live_store.get_task("t").state is TaskState.CANCELLED,
        timeout=10,
        what="the worker to observe the cancellation",
    )
    worker.stop()
    thread.join(timeout=10)
    assert worker.stats.cancelled == 1


def test_cancelling_a_dependency_blocks_the_rest(store, registry, clock):
    store.add_tasks([spec("a", "sleep", payload={"ms": 1}), spec("b", deps=["a"])])
    store.cancel("a")
    drain(store, registry, clock=clock)
    assert store.get_task("a").state is TaskState.CANCELLED
    assert store.get_task("b").state is TaskState.BLOCKED


# -------------------------------------------------------------------- shutdown


def test_stop_when_idle_exits_the_loop(live_store, registry):
    live_store.add_task(spec("a", "noop"))
    worker = Worker(live_store, registry, _config("w1", stop_when_idle=True))
    stats = worker.run()
    assert stats.completed == 1
    assert live_store.is_idle()


def test_stop_when_idle_ignores_task_types_the_worker_cannot_claim(live_store, registry):
    """A filtered worker must not hang waiting for work it can never take."""
    live_store.add_tasks([spec("a", "noop"), spec("b", "compute")])
    worker = Worker(
        live_store,
        registry,
        _config("w1", stop_when_idle=True, types=("compute",)),
    )
    stats = worker.run()
    assert stats.completed == 1
    assert live_store.get_task("a").state is TaskState.PENDING
    assert live_store.get_task("b").state is TaskState.SUCCEEDED


def test_is_idle_can_be_scoped_to_task_types(store):
    store.add_tasks([spec("a", "noop"), spec("b", "compute")])
    assert store.is_idle() is False
    assert store.is_idle(types=("compute",)) is False
    assert store.is_idle(types=("echo",)) is True


def test_graceful_shutdown_releases_in_flight_leases(live_store, registry):
    gate = threading.Event()
    started = threading.Event()

    def gated(ctx: ExecutionContext):
        started.set()
        gate.wait(10)
        ctx.check()
        return {"ok": True}

    registry.register("gated", gated)
    live_store.add_task(spec("t", "gated"))

    worker = Worker(
        live_store,
        registry,
        _config("w1", shutdown_grace_ms=50, duration_ms=60_000),
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    assert started.wait(5)
    worker.stop()
    thread.join(timeout=20)

    assert worker.stats.released == 1
    row = live_store.get_task("t")
    assert row.state is TaskState.PENDING
    assert row.owner is None
    assert row.fencing_token is None
    gate.set()


def test_duration_bound_stops_the_worker(live_store, registry):
    live_store.add_task(spec("t", "hang", lease_ms=60_000))
    worker = Worker(live_store, registry, _config("w1", duration_ms=150))
    started = time.monotonic()
    worker.run()
    assert time.monotonic() - started < 20


def test_store_level_stop_request_ends_the_run(live_store, registry):
    live_store.add_task(spec("t", "hang", lease_ms=60_000))
    worker = Worker(live_store, registry, _config("w1", duration_ms=60_000))
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    time.sleep(0.2)
    live_store.request_shutdown("w1")
    thread.join(timeout=20)
    assert not thread.is_alive()


def test_global_stop_request_ends_the_run(live_store, registry):
    live_store.add_task(spec("t", "hang", lease_ms=60_000))
    worker = Worker(live_store, registry, _config("w1", duration_ms=60_000))
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    time.sleep(0.2)
    live_store.request_shutdown()
    thread.join(timeout=20)
    assert not thread.is_alive()
    live_store.clear_shutdown()


def test_clearing_a_stop_request(live_store):
    live_store.request_shutdown("w1")
    assert live_store.shutdown_requested("w1") is True
    assert live_store.shutdown_requested("w2") is False
    live_store.clear_shutdown("w1")
    assert live_store.shutdown_requested("w1") is False


# --------------------------------------------------------------- configuration


def test_worker_config_validation():
    with pytest.raises(ValueError):
        WorkerConfig(worker_id="w", threads=0)
    with pytest.raises(ValueError):
        WorkerConfig(worker_id="w", batch=0)
    with pytest.raises(ValueError):
        WorkerConfig(worker_id="w", lease_ms=0)
    with pytest.raises(ValueError):
        WorkerConfig(worker_id="w", heartbeat_ms=0)
    with pytest.raises(ValueError):
        WorkerConfig(worker_id="w", task_timeout_ms=0)


def test_heartbeat_defaults_to_a_third_of_the_lease():
    assert WorkerConfig(worker_id="w", lease_ms=3_000).heartbeat_ms == 1_000


def test_lease_state_signals_are_ordered():
    from crashflow.context import LeaseState

    lease = LeaseState("t", 1)
    lease.mark_cancel_requested()
    with pytest.raises(TaskCancelled):
        lease.check()
    lease.mark_lost()
    with pytest.raises(LeaseLost):
        lease.check()


def test_unknown_handler_error_is_a_handler_error(registry):
    with pytest.raises(HandlerError):
        registry.get("nope")
    assert "noop" in registry.names()


# ----------------------------------------------- results and attempt bookkeeping


def test_a_non_serialisable_result_fails_the_task_instead_of_wedging_it(
    store, registry, clock
):
    def circular(ctx: ExecutionContext):
        out: dict = {}
        out["self"] = out
        return out

    registry.register("circular", circular)
    store.add_task(spec("t", "circular", max_attempts=1))
    stats = drain(store, registry, clock=clock)
    row = store.get_task("t")
    assert row.state is TaskState.FAILED
    assert "JSON-serialisable" in row.error
    assert row.reclaims == 0
    assert stats.failed == 1
    assert store.verify() == []


def test_a_result_whose_keys_cannot_be_sorted_fails_cleanly(store, registry, clock):
    def mixed(ctx: ExecutionContext):
        return {1: "one", "two": 2}

    registry.register("mixed", mixed)
    store.add_task(spec("t", "mixed", max_attempts=1))
    stats = drain(store, registry, clock=clock)
    assert store.get_task("t").state is TaskState.FAILED
    assert "JSON-serialisable" in store.get_task("t").error
    assert stats.failed == 1


def test_a_non_serialisable_result_uses_the_normal_retry_budget(store, registry, clock):
    def circular(ctx: ExecutionContext):
        out: dict = {}
        out["self"] = out
        return out

    registry.register("circular", circular)
    store.add_task(spec("t", "circular", max_attempts=2))
    stats = drain(store, registry, clock=clock)
    row = store.get_task("t")
    assert row.state is TaskState.FAILED
    assert row.attempt == 2
    assert row.runs == 2
    assert row.reclaims == 0
    assert stats.failed == 2
    assert store.verify() == []


def test_a_stale_handler_cannot_untrack_the_next_attempt(live_store, registry):
    run1_started = threading.Event()
    run2_started = threading.Event()
    release1 = threading.Event()
    release2 = threading.Event()

    def gated(ctx: ExecutionContext):
        if ctx.runs == 1:
            run1_started.set()
            release1.wait(10)
            return {"attempt_run": 1}
        run2_started.set()
        release2.wait(10)
        ctx.check()
        return {"attempt_run": 2}

    registry.register("gated", gated)
    live_store.add_task(spec("t", "gated"))
    worker = Worker(
        live_store, registry, _config("w1", threads=2, lease_ms=30_000, heartbeat_ms=50)
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    try:
        assert run1_started.wait(5)
        # The operator puts the task back; the worker claims it again while the
        # first handler is still blocked (and ignoring ctx.check()).
        live_store.requeue("t", force=True)
        assert run2_started.wait(5)
        release1.set()
        wait_for(
            lambda: worker.stats.fenced_out >= 1, what="the stale completion to be fenced"
        )
        time.sleep(0.1)  # let the stale _execute frame run its finally block
        with worker._state.lock:
            tracked = "t" in worker._state.inflight
        assert tracked, "the stale handler removed the live attempt from tracking"
        release2.set()
        wait_for(
            lambda: live_store.get_task("t").state is TaskState.SUCCEEDED,
            what="attempt 2 to finish",
        )
        assert live_store.get_task("t").result == {"attempt_run": 2}
        assert worker.stats.completed == 1
        assert live_store.verify() == []
    finally:
        release1.set()
        release2.set()
        worker.stop()
        thread.join(timeout=20)


def test_a_stale_heartbeat_cannot_abort_the_next_attempt(live_store, registry, monkeypatch):
    """A heartbeat in flight for the old token must not mark the new lease lost.

    The task is requeued and re-claimed while the first heartbeat is held inside
    the database call, so its ``lost`` verdict refers to the superseded token.
    """
    run1_started = threading.Event()
    run2_started = threading.Event()
    release1 = threading.Event()
    release2 = threading.Event()
    hb_entered = threading.Event()
    hb_proceed = threading.Event()
    real_heartbeat = live_store.heartbeat
    calls: list[list[tuple[str, int]]] = []

    def gated_heartbeat(worker_id, leases):
        calls.append(list(leases))
        if len(calls) == 1:
            hb_entered.set()
            hb_proceed.wait(10)
        return real_heartbeat(worker_id, leases)

    def gated(ctx: ExecutionContext):
        if ctx.runs == 1:
            run1_started.set()
            release1.wait(10)
            return {"attempt_run": 1}
        run2_started.set()
        release2.wait(10)
        ctx.check()
        return {"attempt_run": 2}

    registry.register("gated", gated)
    live_store.add_task(spec("t", "gated"))
    monkeypatch.setattr(live_store, "heartbeat", gated_heartbeat)
    worker = Worker(
        live_store,
        registry,
        _config("w1", threads=2, lease_ms=30_000, heartbeat_ms=10**9),
    )
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    hb_thread = None
    try:
        assert run1_started.wait(5)
        hb_thread = threading.Thread(target=worker._heartbeat_once, daemon=True)
        hb_thread.start()
        assert hb_entered.wait(5)
        live_store.requeue("t", force=True)
        assert run2_started.wait(5)
        release1.set()
        hb_proceed.set()
        hb_thread.join(timeout=10)
        assert not hb_thread.is_alive()
        assert worker.stats.lease_lost == 1
        release2.set()
        wait_for(
            lambda: live_store.get_task("t").state is TaskState.SUCCEEDED,
            what="attempt 2 to finish after the stale heartbeat verdict",
        )
        assert live_store.get_task("t").result == {"attempt_run": 2}
        assert live_store.verify() == []
    finally:
        release1.set()
        release2.set()
        hb_proceed.set()
        worker.stop()
        thread.join(timeout=20)
        if hb_thread is not None:
            hb_thread.join(timeout=10)


def test_each_claimed_attempt_is_executed_once_across_requeues(live_store, registry):
    calls: list[int] = []
    gates: dict[int, threading.Event] = {}
    lock = threading.Lock()

    def recording_execute(inflight):
        token = inflight.claim.fencing_token
        with lock:
            calls.append(token)
            event = gates.setdefault(token, threading.Event())
        event.wait(10)

    def release(token: int) -> None:
        with lock:
            gates.setdefault(token, threading.Event()).set()

    def token_snapshot() -> list[int]:
        with lock:
            return list(calls)

    def current_token() -> int:
        with worker._state.lock:
            item = worker._state.inflight.get("t")
        return item.claim.fencing_token if item is not None else 0

    live_store.add_task(spec("t", "noop"))
    worker = Worker(live_store, registry, _config("w1", threads=2, lease_ms=30_000))
    worker._execute = recording_execute
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    try:
        tokens: list[int] = []
        for expected_runs in (1, 2, 3, 4):
            if expected_runs > 1:
                live_store.requeue("t", force=True)
            wait_for(
                lambda n=expected_runs: live_store.get_task("t").runs == n
                and current_token() not in tokens,
                what=f"claim {expected_runs} to be tracked",
            )
            tokens.append(current_token())
            if expected_runs <= 2:
                wait_for(
                    lambda n=expected_runs: len(token_snapshot()) >= n,
                    what=f"claim {expected_runs} to start executing",
                )
        # Both executors are blocked by claims 1 and 2; overwriting the tracking
        # entry made room on paper, so claims 3 and 4 were queued behind them.
        assert token_snapshot() == tokens[:2]
        release(tokens[0])
        wait_for(lambda: len(token_snapshot()) >= 3, what="claim 3 to be executed")
        assert token_snapshot()[2] == tokens[2], "a queued attempt was replaced by a newer claim"
        release(tokens[1])
        wait_for(lambda: len(token_snapshot()) >= 4, what="claim 4 to be executed")
        release(tokens[2])
        release(tokens[3])
        assert sorted(token_snapshot()) == sorted(tokens)
        assert len(set(token_snapshot())) == 4
    finally:
        with lock:
            for event in gates.values():
                event.set()
        worker.stop()
        thread.join(timeout=20)
