"""Process-isolated handlers: real subprocesses, real OS kills."""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from pathlib import Path

import pytest

from crashflow.errors import HandlerError
from crashflow.handlers import HandlerRegistry, load_handler
from crashflow.worker import Worker, WorkerConfig
from tests.helpers import drain, pid_alive, spec, wait_for

BROWSER = "tests.agent_handlers:browser_publish"


class BlockingExternal:
    """Fake external client that blocks until the test releases it."""

    def __init__(self) -> None:
        self.started = threading.Event()
        self.release = threading.Event()

    def call(self, **kwargs):
        self.started.set()
        self.release.wait(5)
        return {"echo": kwargs.get("params", {}).get("tag"), "blocking": True}


@contextmanager
def running_worker(store, registry, *, external=None, **overrides):
    config_kwargs = {
        "worker_id": "w-iso",
        "threads": 1,
        "batch": 1,
        "lease_ms": 2_000,
        "heartbeat_ms": 50,
        "reap_ms": 100,
        "poll_ms": 10,
        "shutdown_grace_ms": 100,
        "install_signal_handlers": False,
    }
    config_kwargs.update(overrides)
    worker = Worker(store, registry, WorkerConfig(**config_kwargs), external=external)
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    try:
        yield worker
    finally:
        worker.stop()
        thread.join(timeout=15)
        assert not thread.is_alive(), "worker thread did not stop"


def _read_pid(path: Path) -> int:
    wait_for(lambda: path.exists() and path.read_text(encoding="utf-8").strip() != "", what="pid")
    return int(path.read_text(encoding="utf-8").strip())


def test_isolated_happy_path_publishes_once(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("browser", BROWSER)
    site_db = str(tmp_path / "site.db")
    live_store.add_task(
        spec("post", "browser", payload={"site_db": site_db, "text": "fake isolated hello"})
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "succeeded"
    assert row.result == {"published": True, "text": "fake isolated hello"}
    from tests.agent_handlers import site_count

    assert site_count(site_db, "fake isolated hello") == 1
    assert live_store.load_checkpoint("post") == {}
    assert live_store.verify() == []


def test_isolated_notes_and_stdout_do_not_corrupt_protocol(live_store):
    registry = HandlerRegistry()
    registry.register_isolated("noisy", "tests.agent_handlers:noisy_handler")
    live_store.add_task(spec("n", "noisy"))
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    row = live_store.get_task("n")
    assert row.state == "succeeded"
    assert row.result == {"ok": True, "_notes": {"from_child": True}}


def test_isolated_external_call_is_proxied_through_parent(live_store, ext_client, ext_service):
    registry = HandlerRegistry()
    registry.register_isolated("external", "crashflow.handlers:handle_external")
    live_store.add_task(
        spec(
            "ext-job",
            "external",
            payload={"operation": "echo", "params": {"value": "fake external post"}},
        )
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
        external=ext_client,
    )
    assert worker.run_once() == 1
    row = live_store.get_task("ext-job")
    assert row.state == "succeeded"
    assert ext_service.effect_count("task:ext-job") == 1
    assert live_store.verify() == []


def test_isolated_registry_validates_targets():
    registry = HandlerRegistry()
    with pytest.raises(HandlerError):
        registry.register_isolated("bad", "not-a-target")
    with pytest.raises(HandlerError):
        registry.register_isolated("bad", "tests.agent_handlers:missing_function")
    with pytest.raises(HandlerError):
        registry.register_isolated("bad", "tests.no_such_module_xyz:handler")
    assert "bad" not in registry
    registry.register_isolated("browser", BROWSER)
    assert registry.isolated_target("browser") == BROWSER
    assert "browser" in registry
    assert "browser" in registry.names()
    assert load_handler(BROWSER) is not None


def test_timeout_force_kills_non_cooperative_child(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("hang", "tests.agent_handlers:hang_forever_isolated")
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    live_store.add_task(
        spec(
            "hang",
            "hang",
            timeout_ms=2_000,
            max_attempts=1,
            payload={"pid_file": str(pid_file), "ready_file": str(ready_file)},
        )
    )
    with running_worker(live_store, registry) as worker:
        pid = _read_pid(pid_file)
        assert pid_alive(pid)
        wait_for(lambda: live_store.get_task("hang").state == "failed", what="task failed")
        wait_for(lambda: not pid_alive(pid), what="hidden child to be killed")
    row = live_store.get_task("hang")
    assert row.state == "failed"
    assert row.error is not None and "timeout" in row.error
    assert worker.stats.timeouts >= 1
    assert live_store.verify() == []


def test_timeout_with_open_effect_parks_unknown_and_kills_child(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("hang_marker", "tests.agent_handlers:hang_with_marker")
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    live_store.add_task(
        spec(
            "post",
            "hang_marker",
            timeout_ms=2_000,
            max_attempts=3,
            payload={
                "pid_file": str(pid_file),
                "ready_file": str(ready_file),
                "text": "fake hung publish",
            },
        )
    )
    with running_worker(live_store, registry):
        pid = _read_pid(pid_file)
        wait_for(lambda: ready_file.exists(), what="ready signal")
        wait_for(lambda: live_store.get_task("post").state == "unknown", what="unknown state")
        wait_for(lambda: not pid_alive(pid), what="hidden child to be killed")

    row = live_store.get_task("post")
    assert row.state == "unknown"
    assert [e["effect"] for e in live_store.uncertain_effects("post")] == ["publish"]
    # Parked unknown: no worker may claim it again.
    assert live_store.claim("other") == []
    assert live_store.verify() == []


def test_cancel_force_kills_blocked_child(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("hang", "tests.agent_handlers:hang_forever_isolated")
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    live_store.add_task(
        spec(
            "hang",
            "hang",
            payload={"pid_file": str(pid_file), "ready_file": str(ready_file)},
        )
    )
    with running_worker(live_store, registry) as worker:
        pid = _read_pid(pid_file)
        assert pid_alive(pid)
        assert live_store.cancel("hang", reason="operator cancelled") == "cancel_requested"
        wait_for(lambda: live_store.get_task("hang").state == "cancelled", what="cancelled")
        wait_for(lambda: not pid_alive(pid), what="hidden child to be killed")
    assert worker.stats.cancelled >= 1
    assert live_store.claim("other") == []
    assert live_store.verify() == []


def test_lease_loss_force_kills_child(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("hang", "tests.agent_handlers:hang_forever_isolated")
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    live_store.add_task(
        spec(
            "hang",
            "hang",
            payload={"pid_file": str(pid_file), "ready_file": str(ready_file)},
        )
    )
    with running_worker(live_store, registry, lease_ms=5_000) as worker:
        pid = _read_pid(pid_file)
        assert pid_alive(pid)
        # Simulate another reaper deciding this lease expired long ago, then the
        # operator cancels the task. The running worker's token is now stale.
        future = live_store.clock.now_ms() + 60_000
        assert live_store.reclaim_expired(now=future) == 1
        assert live_store.cancel("hang", reason="after reclaim") == "cancelled"
        wait_for(lambda: worker.stats.lease_lost >= 1, what="worker to observe lease loss")
        wait_for(lambda: not pid_alive(pid), what="fenced child to be killed")
    assert live_store.get_task("hang").state == "cancelled"
    assert live_store.verify() == []


def test_isolated_approval_pause_and_resume(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("approval", "tests.agent_handlers:approval_publish")
    from tests.agent_handlers import site_count

    site_db = str(tmp_path / "site.db")
    live_store.add_task(
        spec("post", "approval", payload={"site_db": site_db, "text": "fake approved post"})
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    assert worker.stats.paused == 1
    assert live_store.get_task("post").state == "awaiting_approval"
    assert site_count(site_db, "fake approved post") == 0
    assert live_store.load_checkpoint("post")["draft"] == "fake approved post"
    assert live_store.approve("post", "publish") is True
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "succeeded"
    assert row.result == {"published": True, "draft": "fake approved post"}
    assert site_count(site_db, "fake approved post") == 1
    assert live_store.approvals("post") == []
    assert live_store.verify() == []


def test_isolated_child_hard_crash_after_publish_parks_unknown(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("browser", BROWSER)
    from tests.agent_handlers import site_count

    site_db = str(tmp_path / "site.db")
    live_store.add_task(
        spec(
            "post",
            "browser",
            max_attempts=5,
            payload={
                "site_db": site_db,
                "text": "fake published then crash",
                "mode": "crash_after_publish",
            },
        )
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "unknown"
    assert [e["effect"] for e in live_store.uncertain_effects("post")] == ["publish"]
    assert site_count(site_db, "fake published then crash") == 1
    assert worker.stats.failed == 1

    # No automatic retry, ever.
    assert worker.run_once() == 0
    assert live_store.claim("w2") == []
    assert site_count(site_db, "fake published then crash") == 1
    assert live_store.get_task("post").state == "unknown"
    assert live_store.verify() == []


def test_isolated_checkpoint_resumes_after_child_crash(live_store, clock, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("walk", "tests.agent_handlers:checkpoint_steps")
    log_file = tmp_path / "steps.log"
    live_store.add_task(
        spec(
            "walk",
            "walk",
            max_attempts=3,
            payload={
                "steps": ["open", "fill", "verify", "publish"],
                "log_file": str(log_file),
                "crash_on_step": 2,
                "pid_file": str(tmp_path / "child.pid"),
            },
        )
    )
    stats = drain(live_store, registry, clock=clock)
    assert stats.completed == 1
    row = live_store.get_task("walk")
    assert row.state == "succeeded"
    assert row.result == {"done": 4, "steps_done": 4}
    assert row.attempt == 1
    lines = log_file.read_text(encoding="utf-8").splitlines()
    assert lines == ["open", "fill", "verify", "publish"]
    assert live_store.load_checkpoint("walk") == {}
    assert live_store.verify() == []


def test_isolated_child_crash_after_end_retries_without_duplicate(live_store, tmp_path):
    """Real process death right after the atomic end+checkpoint write.

    The marker is closed and the confirmed checkpoint is already durable, so
    the retry verifies the page instead of publishing a second post.
    """
    from tests.agent_handlers import site_count

    registry = HandlerRegistry()
    registry.register_isolated("browser", BROWSER)
    site_db = str(tmp_path / "site.db")
    text = "fake post: crash after atomic end"
    pid_file = tmp_path / "child.pid"
    live_store.add_task(
        spec(
            "post",
            "browser",
            max_attempts=3,
            payload={
                "site_db": site_db,
                "text": text,
                "mode": "crash_after_end",
                "pid_file": str(pid_file),
            },
        )
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    pid = _read_pid(pid_file)
    wait_for(lambda: not pid_alive(pid), what="crashed child to exit")
    row = live_store.get_task("post")
    assert row.state == "pending"
    assert row.attempt == 1
    assert live_store.uncertain_effects("post") == []
    assert live_store.load_checkpoint("post") == {
        "publish_confirmed": True,
        "text": text,
    }
    assert site_count(site_db, text) == 1

    stats = drain(live_store, registry)
    assert stats.completed == 1
    row = live_store.get_task("post")
    assert row.state == "succeeded"
    assert row.result["published"] is True
    assert row.result.get("verified") is True
    assert site_count(site_db, text) == 1
    assert live_store.load_checkpoint("post") == {}
    assert live_store.verify() == []


def test_isolated_approval_is_bound_to_exact_content(live_store, tmp_path):
    from tests.agent_handlers import site_count

    registry = HandlerRegistry()
    registry.register_isolated("approval", "tests.agent_handlers:approval_publish")
    site_db = str(tmp_path / "site.db")
    text = "fake isolated approved post"
    live_store.add_task(
        spec("post", "approval", payload={"site_db": site_db, "text": text})
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    assert live_store.get_task("post").state == "awaiting_approval"
    assert live_store.approvals("post")[0]["details"] == {"text": text}
    assert live_store.approve("post", "publish") is True

    # An approval row recorded for different content must not authorise this run.
    live_store.db.write(
        lambda conn: conn.execute(
            "UPDATE approvals SET details = ? WHERE task_id = 'post' AND action = 'publish'",
            ('{"text":"fake different content"}',),
        )
    )
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "awaiting_approval"
    assert worker.stats.paused == 2
    approval = live_store.approvals("post")[0]
    assert approval["decision"] == "pending"
    assert approval["details"] == {"text": text}
    assert site_count(site_db, text) == 0

    assert live_store.approve("post", "publish") is True
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "succeeded"
    assert site_count(site_db, text) == 1
    assert live_store.verify() == []


def test_isolated_approval_crash_after_publish_resumes_verified(live_store, tmp_path):
    from tests.agent_handlers import site_count

    registry = HandlerRegistry()
    registry.register_isolated("approval", "tests.agent_handlers:approval_publish")
    site_db = str(tmp_path / "site.db")
    text = "fake approved crash post"
    pid_file = tmp_path / "child.pid"
    live_store.add_task(
        spec(
            "post",
            "approval",
            max_attempts=3,
            payload={
                "site_db": site_db,
                "text": text,
                "mode": "crash_after_publish",
                "pid_file": str(pid_file),
            },
        )
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    assert live_store.get_task("post").state == "awaiting_approval"
    assert site_count(site_db, text) == 0
    assert live_store.approve("post", "publish") is True

    assert worker.run_once() == 1
    pid = _read_pid(pid_file)
    wait_for(lambda: not pid_alive(pid), what="crashed child to exit")
    row = live_store.get_task("post")
    assert row.state == "pending"
    assert live_store.uncertain_effects("post") == []
    # The confirmed checkpoint survived the hard crash and was not replaced
    # by the draft state on recovery.
    assert live_store.load_checkpoint("post") == {
        "draft": text,
        "stage": "published",
        "publish_confirmed": True,
    }
    assert site_count(site_db, text) == 1

    stats = drain(live_store, registry)
    assert stats.completed == 1
    row = live_store.get_task("post")
    assert row.state == "succeeded"
    assert row.result == {"published": True, "verified": True, "draft": text}
    assert site_count(site_db, text) == 1
    assert live_store.load_checkpoint("post") == {}
    assert live_store.approvals("post") == []
    kinds = [e["event"] for e in live_store.events(task_id="post")]
    assert "outcome_unknown" not in kinds
    assert live_store.verify() == []


def test_fenced_child_write_kills_child_instead_of_letting_it_continue(live_store, tmp_path):
    import time

    from crashflow.models import TaskState

    registry = HandlerRegistry()
    registry.register_isolated("fenced", "tests.agent_handlers:catch_lease_lost_and_continue")
    ready = tmp_path / "ready"
    go = tmp_path / "go"
    side = tmp_path / "side-effect"
    live_store.add_task(
        spec(
            "t",
            "fenced",
            payload={
                "side_file": str(side),
                "ready_file": str(ready),
                "go_file": str(go),
            },
        )
    )
    with running_worker(live_store, registry, heartbeat_ms=10**9, lease_ms=30_000) as worker:
        wait_for(ready.exists, timeout=10, what="isolated child to start")
        live_store.db.write(
            lambda conn: conn.execute(
                "UPDATE tasks SET fencing_token = fencing_token + 100 WHERE id = 't'"
            )
        )
        go.write_text("go", encoding="utf-8")
        wait_for(
            lambda: worker.stats.lease_lost >= 1,
            timeout=10,
            what="the fenced write to be detected",
        )
        time.sleep(0.2)
        assert not side.exists(), "the child swallowed LeaseLost and kept running"
        assert live_store.get_task("t").state is TaskState.RUNNING

    live_store.db.write(
        lambda conn: conn.execute(
            "UPDATE tasks SET lease_expires_at = 1 WHERE id = 't'"
        )
    )
    assert live_store.reclaim_expired() == 1
    assert live_store.get_task("t").state is TaskState.PENDING
    assert live_store.verify() == []


def test_timeout_kills_child_blocked_in_proxied_external_call(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("slowcall", "tests.agent_handlers:call_external_then_mark")
    registry.register("quick", lambda _ctx: {"quick": True})
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    after_file = tmp_path / "after"
    live_store.add_task(
        spec(
            "blocked-call",
            "slowcall",
            timeout_ms=300,
            max_attempts=1,
            payload={
                "pid_file": str(pid_file),
                "ready_file": str(ready_file),
                "after_file": str(after_file),
                "text": "fake blocking call",
            },
        )
    )
    live_store.add_task(spec("next", "quick"))
    blocking = BlockingExternal()
    with running_worker(
        live_store,
        registry,
        external=blocking,
        lease_ms=2_000,
        heartbeat_ms=50,
        reap_ms=10**9,
    ) as worker:
        try:
            pid = _read_pid(pid_file)
            wait_for(lambda: blocking.started.is_set(), what="external call to start")
            wait_for(
                lambda: live_store.get_task("blocked-call").state == "failed",
                what="blocked call task to time out",
            )
            wait_for(lambda: not pid_alive(pid), what="blocked child to be killed")
            # The single executor slot must be free while the external call is
            # still blocked in the parent.
            wait_for(
                lambda: live_store.get_task("next").state == "succeeded",
                what="next task to run on the freed executor",
            )
            assert not blocking.release.is_set()
            assert not after_file.exists()
            row = live_store.get_task("blocked-call")
            assert row.error is not None and "timeout" in row.error
            assert worker.stats.timeouts >= 1
        finally:
            blocking.release.set()
    assert live_store.verify() == []


def test_isolated_run_once_enforces_timeout_and_kills_child(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("slow", "tests.agent_handlers:slow_isolated_handler")
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    finished_file = tmp_path / "finished"
    live_store.add_task(
        spec(
            "slow-once",
            "slow",
            timeout_ms=200,
            max_attempts=1,
            payload={
                "pid_file": str(pid_file),
                "ready_file": str(ready_file),
                "finished_file": str(finished_file),
                "seconds": 2.0,
            },
        )
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(
            worker_id="w1",
            threads=1,
            lease_ms=2_000,
            heartbeat_ms=40,
            reap_ms=10**9,
            poll_ms=10,
            install_signal_handlers=False,
        ),
    )
    started = time.monotonic()
    assert worker.run_once() == 1
    elapsed = time.monotonic() - started
    pid = _read_pid(pid_file)
    wait_for(lambda: not pid_alive(pid), what="timed out child to be killed")
    row = live_store.get_task("slow-once")
    assert row.state == "failed"
    assert row.error is not None and "timeout" in row.error
    assert worker.stats.timeouts >= 1
    assert not finished_file.exists()
    assert elapsed < 1.2, f"run_once blocked for {elapsed:.2f}s past the task timeout"
    assert live_store.verify() == []


def test_isolated_stale_worker_cannot_resume_on_old_approval(live_store, tmp_path):
    from tests.agent_handlers import approval_gated_side_effect

    before = tmp_path / "before"
    after = tmp_path / "after"
    side = tmp_path / "side"
    live_store.add_task(
        spec(
            "post",
            "approval_gated",
            lease_ms=100,
            payload={
                "text": "fake isolated gated post",
                "gate_before": {"w1": str(before)},
                "gate_after": {"w2": str(after)},
                "side_file": str(side),
            },
        )
    )
    setup_registry = HandlerRegistry()
    setup_registry.register("approval_gated", approval_gated_side_effect)
    setup_worker = Worker(
        live_store,
        setup_registry,
        WorkerConfig(worker_id="setup", threads=1, install_signal_handlers=False),
    )
    assert setup_worker.run_once() == 1
    assert live_store.get_task("post").state == "awaiting_approval"
    assert live_store.approve("post", "publish") is True

    registry = HandlerRegistry()
    registry.register_isolated(
        "approval_gated", "tests.agent_handlers:approval_gated_side_effect"
    )
    w1 = Worker(
        live_store,
        registry,
        WorkerConfig(
            worker_id="w1",
            threads=1,
            heartbeat_ms=10**9,
            reap_ms=10**9,
            install_signal_handlers=False,
        ),
    )
    w2 = Worker(
        live_store,
        registry,
        WorkerConfig(
            worker_id="w2",
            threads=1,
            heartbeat_ms=10**9,
            reap_ms=10**9,
            install_signal_handlers=False,
        ),
    )
    w1_thread = threading.Thread(target=w1.run_once, daemon=True)
    w1_thread.start()
    wait_for(before.with_name(before.name + ".ready").exists, timeout=10, what="w1 stdin gate")
    ready_text = before.with_name(before.name + ".ready").read_text(encoding="utf-8").strip()
    w1_pid = int(ready_text)
    assert pid_alive(w1_pid)
    wait_for(
        lambda: live_store.reclaim_expired() == 1,
        timeout=10,
        what="w1 lease to expire",
    )
    assert live_store.get_task("post").state == "pending"

    w2_thread = threading.Thread(target=w2.run_once, daemon=True)
    w2_thread.start()
    wait_for(after.with_name(after.name + ".approved").exists, timeout=10, what="w2 gate")
    before.write_text("go", encoding="utf-8")
    w1_thread.join(timeout=10)
    assert not w1_thread.is_alive()
    assert w1.stats.lease_lost == 1
    wait_for(lambda: not pid_alive(w1_pid), timeout=10, what="stale child to be killed")
    assert not side.exists()

    after.write_text("go", encoding="utf-8")
    w2_thread.join(timeout=10)
    assert not w2_thread.is_alive()
    row = live_store.get_task("post")
    assert row.state == "succeeded"
    assert side.read_text(encoding="utf-8").splitlines() == ["w2"]
    assert live_store.verify() == []


def test_isolated_wrong_effect_end_parks_unknown_without_checkpoint(live_store):
    registry = HandlerRegistry()
    registry.register_isolated("wrongend", "tests.agent_handlers:close_wrong_effect")
    live_store.add_task(spec("post", "wrongend", max_attempts=3))
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "unknown"
    assert [e["effect"] for e in live_store.uncertain_effects("post")] == ["publish"]
    assert live_store.load_checkpoint("post") == {}
    assert row.result is None
    assert row.error is not None and "no open uncertain effect" in row.error
    assert worker.run_once() == 0
    assert live_store.claim("w2") == []
    assert live_store.verify() == []


def test_cancel_kills_child_blocked_in_proxied_external_call(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register_isolated("slowcall", "tests.agent_handlers:call_external_then_mark")
    pid_file = tmp_path / "child.pid"
    ready_file = tmp_path / "ready"
    after_file = tmp_path / "after"
    live_store.add_task(
        spec(
            "blocked-cancel",
            "slowcall",
            payload={
                "pid_file": str(pid_file),
                "ready_file": str(ready_file),
                "after_file": str(after_file),
                "text": "fake blocking call to cancel",
            },
        )
    )
    blocking = BlockingExternal()
    with running_worker(
        live_store,
        registry,
        external=blocking,
        lease_ms=2_000,
        heartbeat_ms=50,
        reap_ms=10**9,
    ) as worker:
        try:
            pid = _read_pid(pid_file)
            wait_for(lambda: blocking.started.is_set(), what="external call to start")
            assert live_store.cancel("blocked-cancel") == "cancel_requested"
            wait_for(
                lambda: live_store.get_task("blocked-cancel").state == "cancelled",
                timeout=10,
                what="blocked call task to be cancelled",
            )
            wait_for(lambda: not pid_alive(pid), what="blocked child to be killed")
            assert not after_file.exists()
            assert worker.stats.cancelled >= 1
            assert not blocking.release.is_set()
        finally:
            blocking.release.set()
    assert live_store.verify() == []


def test_isolated_begin_invalid_effect_name_is_rejected(live_store):
    registry = HandlerRegistry()
    registry.register_isolated("badbegin", "tests.agent_handlers:begin_effect_from_payload")
    live_store.add_task(
        spec("post", "badbegin", max_attempts=1, payload={"effect": 123})
    )
    worker = Worker(
        live_store,
        registry,
        WorkerConfig(worker_id="w1", threads=1, install_signal_handlers=False),
    )
    assert worker.run_once() == 1
    row = live_store.get_task("post")
    assert row.state == "failed"
    assert row.error == "HandlerError: effect name must be non-empty"
    assert live_store.uncertain_effects("post") == []
    assert live_store.verify() == []
