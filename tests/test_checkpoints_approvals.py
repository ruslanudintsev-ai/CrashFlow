"""Intermediate state (checkpoints) and human approval pauses."""

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from crashflow.errors import TaskNotFound
from crashflow.handlers import HandlerRegistry, default_registry
from crashflow.worker import Worker, WorkerConfig
from tests.agent_handlers import (
    approval_gated_side_effect,
    approval_publish,
    checkpoint_then_raise,
    site_count,
    site_publish,
)
from tests.helpers import drain, spec, wait_for

# ---------------------------------------------------------------- checkpoints


def test_checkpoint_is_fenced_and_restored_on_next_claim(store):
    store.add_task(spec("t"))
    first = store.claim("w1")[0]
    assert first.checkpoint == {}

    assert store.save_checkpoint("t", first.fencing_token, {"step": 1, "pages": ["a"]}) is True
    assert store.load_checkpoint("t") == {"step": 1, "pages": ["a"]}

    # A stale token cannot overwrite the current owner's state.
    assert store.save_checkpoint("t", first.fencing_token + 1, {"step": 99}) is False
    assert store.load_checkpoint("t") == {"step": 1, "pages": ["a"]}

    assert store.release("w1", [("t", first.fencing_token)]) == 1
    second = store.claim("w2")[0]
    assert second.fencing_token > first.fencing_token
    assert second.checkpoint == {"step": 1, "pages": ["a"]}
    assert store.load_checkpoint("t") == {"step": 1, "pages": ["a"]}


@pytest.mark.parametrize("terminal", ["succeeded", "failed", "cancelled"])
def test_terminal_state_clears_checkpoint_and_other_handler_data(store, terminal):
    store.add_task(spec("t", max_attempts=1))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.save_checkpoint("t", token, {"canary": "TOP-SECRET-CANARY"})
    assert store.begin_uncertain_effect("t", token, "publish", details={"canary": "x"})
    # Events must never carry checkpoint or marker contents.
    events_blob = json.dumps(store.events())
    assert "TOP-SECRET-CANARY" not in events_blob

    if terminal == "succeeded":
        assert store.complete("t", token, {"ok": True})
    elif terminal == "failed":
        assert store.fail("t", token, "boom", permanent=True)
    else:
        assert store.cancel_running("t", token)

    assert store.get_task("t").state == terminal
    assert store.load_checkpoint("t") == {}
    assert store.uncertain_effects("t") == []
    assert store.approvals("t") == []
    assert store.verify() == []
    rows = store.db.query(
        "SELECT (SELECT COUNT(*) FROM checkpoints) + (SELECT COUNT(*) FROM approvals)"
        " + (SELECT COUNT(*) FROM uncertain_effects) AS n"
    )[0]["n"]
    assert rows == 0


def test_checkpoint_survives_retryable_failure_and_resumes_handler(store, clock):
    registry = HandlerRegistry()
    registry.register("resume", checkpoint_then_raise)
    store.add_task(spec("t", "resume"))
    stats = drain(store, registry, clock=clock)
    assert stats.completed == 1
    row = store.get_task("t")
    assert row.state == "succeeded"
    assert row.result == {"state": {"attempts_seen": [1, 2]}}
    # Finished tasks keep no intermediate state.
    assert store.load_checkpoint("t") == {}
    assert store.verify() == []


def test_checkpoint_tracks_external_page_steps_across_retries(store, clock):
    # A handler that walks pages and checkpoints each step: an ordinary failure
    # retries from the saved position instead of starting over.
    def walk(ctx):
        done = int(ctx.state.get("done", 0))
        ctx.state["done"] = done + 1
        ctx.save_state()
        if ctx.runs == 1:
            from crashflow.errors import HandlerError

            raise HandlerError("page timed out")
        return {"done": ctx.state["done"]}

    registry = HandlerRegistry()
    registry.register("walk", walk)
    store.add_task(spec("t", "walk"))
    drain(store, registry, clock=clock)
    row = store.get_task("t")
    assert row.state == "succeeded"
    assert row.result == {"done": 2}
    assert row.attempt == 1


def test_save_state_requires_bound_store(clock):
    from crashflow.context import ExecutionContext, LeaseState
    from crashflow.errors import HandlerError

    ctx = ExecutionContext(
        task_id="t",
        task_type="x",
        payload={},
        attempt=0,
        runs=1,
        fencing_token=1,
        idempotency_key="task:t",
        worker_id="w",
        lease_ms=1000,
        lease=LeaseState("t", 1),
        clock=clock,
    )
    with pytest.raises(HandlerError):
        ctx.save_state({"a": 1})


# ------------------------------------------------------------------ approvals


def test_worker_pauses_for_approval_then_resumes_with_checkpoint(db, tmp_path, clock):
    from crashflow.retry import RetryPolicy
    from crashflow.store import TaskStore

    store = TaskStore(
        db, clock=clock, retry_policy=RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.0)
    )
    site_db = str(tmp_path / "site.db")
    registry = default_registry()
    registry.register("approval", approval_publish)
    store.add_tasks(
        [
            spec("post", "approval", payload={"site_db": site_db, "text": "hello fake world"}),
            spec("after", "noop", deps=["post"]),
        ]
    )

    stats = drain(store, registry, clock=clock)
    assert stats.paused == 1
    row = store.get_task("post")
    assert row.state == "awaiting_approval"
    assert row.owner is None
    assert row.fencing_token is None
    assert row.lease_expires_at is None
    assert row.started_at is not None
    assert store.load_checkpoint("post") == {"draft": "hello fake world", "stage": "draft"}
    approvals = store.approvals("post")
    assert [(a["action"], a["decision"]) for a in approvals] == [("publish", "pending")]
    assert approvals[0]["details"] == {"text": "hello fake world"}
    assert site_count(site_db, "hello fake world") == 0
    # A waiting task does not keep workers polling, and its dependent is pending.
    assert store.is_idle()
    assert store.get_task("after").state == "pending"
    assert store.get_task("after").pending_deps == 1

    # Running a worker again while still pending approval changes nothing.
    before_events = len(store.events(task_id="post"))
    assert drain(store, registry, clock=clock).claimed == 0
    assert len(store.events(task_id="post")) == before_events
    assert site_count(site_db, "hello fake world") == 0

    assert store.approve("post", "publish", reason="approved in test") is True
    # Approving twice is a no-op.
    assert store.approve("post", "publish") is False
    assert store.approve("post", "other-action") is False
    assert store.get_task("post").state == "pending"

    stats = drain(store, registry, clock=clock)
    assert stats.completed == 2
    post = store.get_task("post")
    assert post.state == "succeeded"
    assert post.result == {"published": True, "draft": "hello fake world"}
    assert store.get_task("after").state == "succeeded"
    assert site_count(site_db, "hello fake world") == 1
    # Terminal cleanup: no checkpoint, approval or uncertain marker survives.
    assert store.load_checkpoint("post") == {}
    assert store.approvals("post") == []
    assert store.uncertain_effects("post") == []
    assert store.verify() == []
    kinds = [e["event"] for e in store.events(task_id="post")]
    assert "approval_requested" in kinds
    assert "approval_granted" in kinds
    assert kinds.index("approval_requested") < kinds.index("succeeded")


def test_deny_cancels_task_blocks_dependents_and_publishes_nothing(db, tmp_path, clock):
    from crashflow.retry import RetryPolicy
    from crashflow.store import TaskStore

    store = TaskStore(
        db, clock=clock, retry_policy=RetryPolicy(base_ms=100, max_ms=1_000, jitter=0.0)
    )
    site_db = str(tmp_path / "site.db")
    registry = default_registry()
    registry.register("approval", approval_publish)
    store.add_tasks(
        [
            spec("post", "approval", payload={"site_db": site_db, "text": "fake draft"}),
            spec("after", "noop", deps=["post"]),
        ]
    )
    drain(store, registry, clock=clock)
    assert store.get_task("post").state == "awaiting_approval"

    assert store.deny("post", "publish", reason="not allowed in test") is True
    assert store.deny("post", "publish") is False
    post = store.get_task("post")
    assert post.state == "cancelled"
    assert post.error is not None and "not allowed in test" in post.error
    assert store.get_task("after").state == "blocked"
    assert site_count(site_db, "fake draft") == 0
    assert store.approvals("post") == []
    assert store.load_checkpoint("post") == {}
    assert store.is_idle()
    stats = drain(store, registry, clock=clock)
    assert stats.claimed == 0
    assert site_count(site_db, "fake draft") == 0
    assert store.verify() == []


def test_approve_and_deny_validate_the_task(store):
    with pytest.raises(TaskNotFound):
        store.approve("missing", "publish")
    with pytest.raises(TaskNotFound):
        store.deny("missing", "publish")
    store.add_task(spec("plain"))
    assert store.approve("plain", "publish") is False
    assert store.deny("plain", "publish") is False


def test_cancel_works_on_awaiting_approval(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.request_approval("a", claim.fencing_token, "publish", details={"text": "x"})
    assert store.get_task("a").state == "awaiting_approval"
    assert store.cancel("a", reason="operator changed their mind") == "cancelled"
    row = store.get_task("a")
    assert row.state == "cancelled"
    assert row.error == "operator changed their mind"
    assert store.approvals("a") == []
    assert store.verify() == []


def test_request_approval_is_fenced(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert not store.request_approval("a", claim.fencing_token + 5, "publish")
    assert store.get_task("a").state == "running"
    assert store.approvals("a") == []


def test_verify_detects_awaiting_approval_without_request(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.request_approval("a", claim.fencing_token, "publish")
    assert store.verify() == []
    store.db.execute("DELETE FROM approvals WHERE task_id = 'a'")
    problems = store.verify()
    assert any(p["kind"] == "awaiting_approval_without_request" for p in problems)


def test_requeue_clears_handler_data(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.save_checkpoint("a", token, {"stage": "draft"})
    assert store.request_approval("a", token, "publish")
    assert store.approve("a", "publish")
    assert store.requeue("a") == 1
    assert store.load_checkpoint("a") == {}
    assert store.approvals("a") == []
    assert store.uncertain_effects("a") == []
    row = store.get_task("a")
    assert row.state == "pending"
    assert row.attempt == 0
    assert row.reclaims == 0


def test_requeue_refuses_an_open_effect_and_keeps_state(store):
    from crashflow.errors import InvalidTask

    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.save_checkpoint("a", token, {"stage": "draft"})
    assert store.request_approval("a", token, "publish")
    assert store.approve("a", "publish")
    store.db.execute(
        "INSERT INTO uncertain_effects(task_id, effect, details, started_at, fencing_token)"
        " VALUES ('a', 'publish', '{}', 1, ?)",
        (token,),
    )
    with pytest.raises(InvalidTask, match="uncertain-effect"):
        store.requeue("a")
    assert store.get_task("a").state == "pending"
    assert store.load_checkpoint("a") == {"stage": "draft"}
    assert store.approvals("a")[0]["decision"] == "approved"
    assert [e["effect"] for e in store.uncertain_effects("a")] == ["publish"]


def test_approval_publish_verifies_confirmed_checkpoint_before_saving_draft(store, clock, tmp_path):
    site_db = str(tmp_path / "site.db")
    text = "fake confirmed post"
    site_publish(site_db, text)
    store.add_task(spec("post", "approval", payload={"site_db": site_db, "text": text}))
    claim = store.claim("w1")[0]
    confirmed = {"draft": text, "stage": "published", "publish_confirmed": True}
    assert store.save_checkpoint("post", claim.fencing_token, confirmed)
    assert store.release("w1", [("post", claim.fencing_token)]) == 1

    registry = default_registry()
    registry.register("approval", approval_publish)
    stats = drain(store, registry, clock=clock)
    assert stats.completed == 1
    assert stats.paused == 0
    row = store.get_task("post")
    assert row.state == "succeeded"
    assert row.result == {"published": True, "verified": True, "draft": text}
    assert site_count(site_db, text) == 1
    assert store.approvals("post") == []
    kinds = [e["event"] for e in store.events(task_id="post")]
    assert "approval_requested" not in kinds
    assert store.verify() == []


def test_approval_is_bound_to_action_and_exact_content(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    details = {"site": "fake-site", "text": "fake content A"}
    assert store.request_approval("a", claim.fencing_token, "publish", details=details)
    assert store.approve("a", "publish") is True
    assert store.approval_decision("a", "publish", details=details) == "approved"
    # Canonical form: key order is irrelevant.
    assert (
        store.approval_decision(
            "a", "publish", details={"text": "fake content A", "site": "fake-site"}
        )
        == "approved"
    )
    assert (
        store.approval_decision(
            "a", "publish", details={"site": "fake-site", "text": "fake content B"}
        )
        is None
    )
    assert (
        store.approval_decision(
            "a", "publish", details={"site": "other-site", "text": "fake content A"}
        )
        is None
    )
    assert store.approval_decision("a", "delete", details=details) is None
    # Omitted details means {}, never a wildcard.
    assert store.approval_decision("a", "publish") is None
    assert store.approval_decision("a", "publish", details={}) is None

    # Same action with changed content requires a fresh human decision.
    second = store.claim("w2")[0]
    changed = {"site": "fake-site", "text": "fake content B"}
    assert store.request_approval("a", second.fencing_token, "publish", details=changed)
    assert store.get_task("a").state == "awaiting_approval"
    assert store.approvals("a")[0]["decision"] == "pending"
    assert store.approvals("a")[0]["details"] == changed
    assert store.approval_decision("a", "publish", details=changed) == "pending"
    assert store.approval_decision("a", "publish", details=details) is None
    assert store.approve("a", "publish") is True
    assert store.approval_decision("a", "publish", details=changed) == "approved"
    assert store.approval_decision("a", "publish", details=details) is None
    assert store.verify() == []


def test_approval_bound_to_action_and_exact_content_with_empty_details(store):
    store.add_task(spec("a"))
    claim = store.claim("w1")[0]
    assert store.request_approval("a", claim.fencing_token, "publish") is True
    assert store.approvals("a")[0]["details"] == {}
    assert store.approve("a", "publish") is True
    assert store.approval_decision("a", "publish") == "approved"
    assert store.approval_decision("a", "publish", details={}) == "approved"
    assert store.approval_decision("a", "publish", details={"text": "other"}) is None
    assert store.verify() == []


def test_approval_decision_is_fenced_when_token_is_supplied(store):
    store.add_task(spec("a"))
    first = store.claim("w1")[0]
    details = {"text": "fake content"}
    assert store.request_approval("a", first.fencing_token, "publish", details=details)
    assert store.approve("a", "publish") is True
    second = store.claim("w2")[0]
    assert second.fencing_token != first.fencing_token
    assert (
        store.approval_decision(
            "a", "publish", details=details, fencing_token=second.fencing_token
        )
        == "approved"
    )
    assert (
        store.approval_decision(
            "a", "publish", details=details, fencing_token=first.fencing_token
        )
        is None
    )
    assert (
        store.approval_decision(
            "a", "publish", details=details, fencing_token=second.fencing_token + 99
        )
        is None
    )
    assert store.release("w2", [("a", second.fencing_token)]) == 1
    assert (
        store.approval_decision(
            "a", "publish", details=details, fencing_token=second.fencing_token
        )
        is None
    )
    assert store.verify() == []


def test_changed_content_requires_fresh_approval_in_worker(store, clock):
    def variant_action(ctx):
        variants = list(ctx.payload["variants"])
        variant = variants[min(ctx.runs - 1, len(variants) - 1)]
        ctx.require_approval("publish", {"text": variant})
        return {"published": variant}

    registry = HandlerRegistry()
    registry.register("variant", variant_action)
    store.add_task(spec("post", "variant", payload={"variants": ["fake A", "fake B"]}))

    first = drain(store, registry, clock=clock)
    assert first.paused == 1
    assert store.get_task("post").state == "awaiting_approval"
    assert store.approvals("post")[0]["decision"] == "pending"
    assert store.approvals("post")[0]["details"] == {"text": "fake A"}
    assert store.approve("post", "publish") is True

    second = drain(store, registry, clock=clock)
    assert second.paused == 1
    assert store.get_task("post").state == "awaiting_approval"
    approval = store.approvals("post")[0]
    assert approval["decision"] == "pending"
    assert approval["details"] == {"text": "fake B"}
    assert store.approve("post", "publish") is True

    third = drain(store, registry, clock=clock)
    assert third.completed == 1
    row = store.get_task("post")
    assert row.state == "succeeded"
    assert row.result == {"published": "fake B"}
    grants = [e for e in store.events(task_id="post") if e["event"] == "approval_granted"]
    assert len(grants) == 2
    assert store.verify() == []


def test_stale_worker_cannot_resume_on_old_approval_in_process(live_store, tmp_path):
    registry = HandlerRegistry()
    registry.register("approval_gated", approval_gated_side_effect)
    side = tmp_path / "side.txt"
    before = tmp_path / "w1.before"
    after = tmp_path / "w2.after"
    payload = {
        "text": "fake approved content",
        "side_file": str(side),
        "gate_before": {"w1": str(before)},
        "gate_after": {"w2": str(after)},
    }
    live_store.add_task(spec("post", "approval_gated", payload=payload, lease_ms=100))

    def config(worker_id: str) -> WorkerConfig:
        return WorkerConfig(
            worker_id=worker_id,
            threads=1,
            batch=1,
            heartbeat_ms=10**9,
            reap_ms=10**9,
            install_signal_handlers=False,
        )

    setup = Worker(live_store, registry, config("setup"))
    assert setup.run_once() == 1
    assert live_store.get_task("post").state == "awaiting_approval"
    assert live_store.approve("post", "publish") is True

    w1 = Worker(live_store, registry, config("w1"))
    w1_thread = threading.Thread(target=w1.run_once)
    w1_thread.start()
    wait_for(
        lambda: Path(str(before) + ".ready").exists(),
        what="w1 to block before require_approval",
    )
    wait_for(
        lambda: live_store.reclaim_expired() == 1,
        timeout=10,
        what="w1 lease to expire",
    )
    assert live_store.get_task("post").state == "pending"

    w2 = Worker(live_store, registry, config("w2"))
    w2_thread = threading.Thread(target=w2.run_once)
    w2_thread.start()
    wait_for(
        lambda: Path(str(after) + ".approved").exists(),
        what="w2 to pass approval with the current lease",
    )

    before.write_text("go", encoding="utf-8")
    w1_thread.join(timeout=10)
    assert not w1_thread.is_alive()
    assert w1.stats.lease_lost == 1
    assert not side.exists()

    after.write_text("go", encoding="utf-8")
    w2_thread.join(timeout=10)
    assert not w2_thread.is_alive()
    assert side.read_text(encoding="utf-8").splitlines() == ["w2"]
    assert live_store.get_task("post").state == "succeeded"
    assert live_store.verify() == []


def test_approval_request_after_cancel_wins_over_parking(store):
    store.add_task(spec("a"))
    store.add_task(spec("b", deps=["a"]))
    claim = store.claim("w1")[0]
    assert store.cancel("a") == "cancel_requested"
    assert store.request_approval("a", claim.fencing_token, "publish") is False
    assert store.get_task("a").state == "cancelled"
    assert store.approvals("a") == []
    assert store.get_task("b").state == "blocked"
    assert store.verify() == []


def test_approve_and_deny_do_not_commit_when_task_left_awaiting(store):
    store.add_task(spec("a"))
    store.add_task(spec("b"))
    a = store.claim("w1")[0]
    assert store.request_approval("a", a.fencing_token, "publish")
    store.db.execute("UPDATE tasks SET state = 'pending' WHERE id = 'a'")
    assert store.approve("a", "publish") is False
    assert store.approvals("a")[0]["decision"] == "pending"
    assert store.get_task("a").state == "pending"

    store.db.execute("UPDATE tasks SET state = 'running', owner = 'w1' WHERE id = 'a'")
    claim = store.claim("w1")[0]
    assert claim.id == "b"
    assert store.request_approval("b", claim.fencing_token, "publish")
    store.db.execute("UPDATE tasks SET state = 'pending' WHERE id = 'b'")
    assert store.deny("b", "publish") is False
    assert store.approvals("b")[0]["decision"] == "pending"
    assert store.get_task("b").state == "pending"


def test_verify_detects_cancel_flag_on_parked_states(store):
    store.add_task(spec("a"))
    store.add_task(spec("b"))
    claim = store.claim("w1")[0]
    assert store.request_approval("a", claim.fencing_token, "publish")
    store.db.execute("UPDATE tasks SET cancel_requested = 1 WHERE id = 'a'")
    assert {"kind": "awaiting_approval_with_cancel_flag", "task_id": "a"} in store.verify()

    claim = store.claim("w1")[0]
    assert store.mark_unknown("b", claim.fencing_token, "page unreadable")
    store.db.execute("UPDATE tasks SET cancel_requested = 1 WHERE id = 'b'")
    assert {"kind": "unknown_with_cancel_flag", "task_id": "b"} in store.verify()


def test_default_registry_has_no_accidental_agent_handlers():
    names = default_registry().names()
    assert "approval" not in names
    assert "browser" not in names
