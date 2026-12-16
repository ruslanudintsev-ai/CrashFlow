"""Unknown external outcomes must never be retried blindly."""

from __future__ import annotations

import json

import pytest

from crashflow.context import ExecutionContext, LeaseState
from crashflow.errors import HandlerError, InvalidTask, TaskNotFound, UncertainOutcome
from crashflow.handlers import HandlerRegistry, default_registry
from tests.agent_handlers import browser_publish, site_count
from tests.helpers import drain, spec


def _registry() -> HandlerRegistry:
    registry = default_registry()
    registry.register("browser", browser_publish)
    return registry


# ------------------------------------------------------------- store contract


def test_fail_with_unresolved_effect_parks_unknown_instead_of_retrying(store, clock):
    store.add_task(spec("t", max_attempts=3))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("t", token, "publish", details={"text": "fake post"})
    assert store.uncertain_effects("t") == [
        {
            "effect": "publish",
            "details": {"text": "fake post"},
            "started_at": clock.now_ms(),
            "fencing_token": token,
        }
    ]

    assert store.fail("t", token, "browser process died")
    row = store.get_task("t")
    assert row.state == "unknown"
    assert row.owner is None
    assert row.fencing_token is None
    assert row.lease_expires_at is None
    assert row.attempt == 0  # no retry was consumed
    assert row.next_run_at == 0
    assert row.error is not None and "publish" in row.error
    assert "browser process died" in row.error
    # The unresolved marker is kept for the operator / reconciliation step.
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]

    unknown_events = [e for e in store.events(task_id="t") if e["event"] == "outcome_unknown"]
    assert len(unknown_events) == 1
    # Events carry structural metadata only: no raw error text.
    assert unknown_events[0]["detail"] == {
        "reason": "handler_failed",
        "effects": ["publish"],
    }
    assert "browser process died" not in json.dumps(store.events())

    assert store.claim("w2") == []
    clock.advance(10_000_000)
    assert store.claim("w2") == []
    assert store.is_idle()
    assert store.verify() == []


def test_fail_after_end_uncertain_effect_retries_normally(store, clock):
    store.add_task(spec("t", max_attempts=3))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("t", token, "publish")
    assert store.end_uncertain_effect("t", token, "publish")
    assert store.uncertain_effects("t") == []

    assert store.fail("t", token, "site rejected before applying")
    row = store.get_task("t")
    assert row.state == "pending"
    assert row.attempt == 1
    clock.advance(1_000)
    assert store.claim("w2") != []


def test_uncertain_effect_markers_are_fenced(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    stale = claim.fencing_token + 50
    assert not store.begin_uncertain_effect("t", stale, "publish")
    assert store.uncertain_effects("t") == []
    assert store.begin_uncertain_effect("t", claim.fencing_token, "publish")
    assert not store.end_uncertain_effect("t", stale, "publish")
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]
    assert store.end_uncertain_effect("t", claim.fencing_token, "publish")
    assert store.uncertain_effects("t") == []


def test_reclaim_expired_with_unresolved_effect_parks_unknown(store, clock):
    store.add_task(spec("t"))
    claim = store.claim("w1", lease_ms=1_000)[0]
    assert store.begin_uncertain_effect("t", claim.fencing_token, "publish")
    clock.advance(1_001)
    assert store.reclaim_expired() == 1
    row = store.get_task("t")
    assert row.state == "unknown"
    assert row.owner is None
    assert row.fencing_token is None
    assert row.reclaims == 1
    # The crashed owner's marker stays until a human resolves it.
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]
    event = [e for e in store.events(task_id="t") if e["event"] == "outcome_unknown"][0]
    assert event["detail"]["reason"] == "lease_expired"
    assert event["detail"]["effects"] == ["publish"]
    assert event["detail"]["reclaims"] == 1
    assert store.reclaim_expired() == 0
    assert store.verify() == []


def test_mark_unknown_after_cancel_transitions_to_cancelled(store):
    store.add_task(spec("t"))
    store.add_task(spec("d", deps=["t"]))
    claim = store.claim("w1")[0]
    assert store.cancel("t") == "cancel_requested"
    assert store.mark_unknown("t", claim.fencing_token, "page state unreadable") is False
    assert store.get_task("t").state == "cancelled"
    assert store.get_task("d").state == "blocked"
    assert store.verify() == []


def test_resolve_unknown_retry_clears_cancel_flag_and_stale_error(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    assert store.mark_unknown("t", claim.fencing_token, "page state unreadable")
    store.db.execute(
        "UPDATE tasks SET cancel_requested = 1, error = 'stale' WHERE id = 't'"
    )
    assert store.resolve_unknown("t", outcome="retry") == "pending"
    row = store.get_task("t")
    assert row.state == "pending"
    assert row.cancel_requested == 0
    assert row.error is None
    assert store.verify() == []
    assert store.claim("w2") != []


def test_requeue_refuses_unknown_and_running_without_force(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    with pytest.raises(InvalidTask, match="running"):
        store.requeue("t")
    assert store.get_task("t").state == "running"
    assert store.mark_unknown("t", claim.fencing_token, "page state unreadable")
    with pytest.raises(InvalidTask, match="unknown"):
        store.requeue("t")
    assert store.get_task("t").state == "unknown"
    assert store.claim("w2") == []

    store.add_task(spec("u"))
    other = store.claim("w2")[0]
    assert store.requeue("u", force=True) == 1
    assert store.get_task("u").state == "pending"
    assert other.fencing_token > 0
    assert store.verify() == []


def test_release_with_unresolved_effect_parks_unknown(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("t", token, "publish")
    assert store.release("w1", [("t", token)]) == 0
    row = store.get_task("t")
    assert row.state == "unknown"
    assert row.owner is None
    assert row.fencing_token is None
    assert row.state != "pending"
    event = [e for e in store.events(task_id="t") if e["event"] == "outcome_unknown"][0]
    assert event["detail"]["reason"] == "released"
    assert store.verify() == []


def test_resolve_unknown_succeeded_unblocks_dependents(store, clock):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("a", token, "publish")
    assert store.fail("a", token, "worker died")
    assert store.get_task("a").state == "unknown"
    assert store.get_task("b").state == "pending"

    assert (
        store.resolve_unknown(
            "a", outcome="succeeded", result={"published": True}, reason="verified on page"
        )
        == "succeeded"
    )
    row = store.get_task("a")
    assert row.state == "succeeded"
    assert row.result == {"published": True}
    assert store.uncertain_effects("a") == []
    assert store.load_checkpoint("a") == {}
    resolved = [e for e in store.events(task_id="a") if e["event"] == "resolved"]
    assert resolved[0]["detail"] == {"outcome": "succeeded"}
    assert "verified on page" not in json.dumps(store.events())
    assert store.get_task("b").pending_deps == 0
    assert store.is_idle(types=["noop"]) is False
    drain(store, default_registry(), clock=clock)
    assert store.get_task("b").state == "succeeded"
    assert store.verify() == []


def test_resolve_unknown_failed_blocks_dependents(store):
    store.add_tasks([spec("a"), spec("b", deps=["a"])])
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("a", token, "publish")
    assert store.fail("a", token, "worker died")
    assert store.resolve_unknown("a", outcome="failed", reason="post never appeared") == "failed"
    a = store.get_task("a")
    assert a.state == "failed"
    assert a.error == "post never appeared"
    assert store.get_task("b").state == "blocked"
    assert store.uncertain_effects("a") == []
    assert store.is_idle()
    assert store.verify() == []


def test_resolve_unknown_validation(store):
    store.add_task(spec("a"))
    with pytest.raises(InvalidTask):
        store.resolve_unknown("a", outcome="succeeded")  # pending, not unknown
    with pytest.raises(TaskNotFound):
        store.resolve_unknown("missing", outcome="succeeded")
    claim = store.claim("w1")[0]
    assert store.mark_unknown("a", claim.fencing_token, "manual unknown")
    with pytest.raises(ValueError):
        store.resolve_unknown("a", outcome="whatever")
    assert store.get_task("a").state == "unknown"


def test_cancel_clears_unknown_task_and_markers(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("t", token, "publish", details={"text": "canary"})
    assert store.fail("t", token, "worker died")
    assert store.cancel("t", reason="never mind") == "cancelled"
    row = store.get_task("t")
    assert row.state == "cancelled"
    assert row.error == "never mind"
    assert store.uncertain_effects("t") == []
    assert store.load_checkpoint("t") == {}
    assert store.verify() == []


def test_mark_unknown_is_fenced(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    assert not store.mark_unknown("t", claim.fencing_token + 1, "stale")
    assert store.get_task("t").state == "running"
    assert store.mark_unknown("t", claim.fencing_token, "fresh")
    assert store.get_task("t").state == "unknown"


# ------------------------------------------------------------ worker behaviour


def test_worker_parks_unknown_on_failure_with_marker_and_never_retries(store, clock, tmp_path):
    site_db = str(tmp_path / "site.db")
    store.add_task(
        spec(
            "post",
            "browser",
            max_attempts=5,
            payload={"site_db": site_db, "text": "fake hello", "mode": "raise_with_marker"},
        )
    )
    stats = drain(store, _registry(), clock=clock)
    assert stats.failed == 1
    assert stats.unknown == 0  # parked by store.fail(), not by UncertainOutcome
    row = store.get_task("post")
    assert row.state == "unknown"
    assert row.attempt == 0
    assert [e["effect"] for e in store.uncertain_effects("post")] == ["publish"]
    assert site_count(site_db, "fake hello") == 0
    assert "browser connection dropped" not in json.dumps(store.events())

    # A second worker does not retry the task, no matter how much time passes.
    stats2 = drain(store, _registry(), clock=clock)
    assert stats2.claimed == 0
    clock.advance(60_000)
    assert store.claim("w9") == []
    assert store.get_task("post").state == "unknown"
    assert store.verify() == []


def test_worker_unknown_then_resolve_retry_runs_again(store, clock, tmp_path):
    site_db = str(tmp_path / "site.db")
    store.add_task(
        spec(
            "post",
            "browser",
            max_attempts=5,
            payload={"site_db": site_db, "text": "fake hello", "mode": "raise_with_marker"},
        )
    )
    drain(store, _registry(), clock=clock)
    assert store.get_task("post").state == "unknown"
    checkpoint = store.load_checkpoint("post")
    assert checkpoint == {"publish_started": True, "text": "fake hello"}

    assert store.resolve_unknown("post", outcome="retry", reason="verified absent") == "pending"
    assert store.uncertain_effects("post") == []
    # An operator-authorised retry keeps the checkpoint.
    assert store.load_checkpoint("post") == checkpoint

    stats = drain(store, _registry(), clock=clock)
    assert stats.completed == 1
    row = store.get_task("post")
    assert row.state == "succeeded"
    assert row.result == {"published": True, "text": "fake hello"}
    assert site_count(site_db, "fake hello") == 1
    assert store.load_checkpoint("post") == {}
    assert store.verify() == []


def test_worker_uncertain_outcome_exception_parks_unknown(store, clock, tmp_path):
    site_db = str(tmp_path / "site.db")
    store.add_task(
        spec(
            "post",
            "browser",
            payload={"site_db": site_db, "text": "fake post", "mode": "uncertain"},
        )
    )
    stats = drain(store, _registry(), clock=clock)
    assert stats.unknown == 1
    row = store.get_task("post")
    assert row.state == "unknown"
    assert row.error is not None and "page state" in row.error
    event = [e for e in store.events(task_id="post") if e["event"] == "outcome_unknown"][0]
    assert event["detail"] == {"reason": "uncertain_outcome"}
    assert "fake post" not in json.dumps(store.events())
    assert site_count(site_db, "fake post") == 0
    stats2 = drain(store, _registry(), clock=clock)
    assert stats2.claimed == 0
    assert site_count(site_db, "fake post") == 0

    assert store.resolve_unknown("post", outcome="retry") == "pending"
    stats3 = drain(store, _registry(), clock=clock)
    assert stats3.completed == 1
    assert store.get_task("post").state == "succeeded"
    assert site_count(site_db, "fake post") == 1
    assert store.verify() == []


def test_worker_failure_after_marker_closed_uses_normal_retry(store, clock, tmp_path):
    site_db = str(tmp_path / "site.db")
    store.add_task(
        spec(
            "post",
            "browser",
            max_attempts=3,
            payload={"site_db": site_db, "text": "fake post", "mode": "raise_after_clear"},
        )
    )
    stats = drain(store, _registry(), clock=clock)
    assert stats.completed == 1
    assert stats.failed == 1
    assert stats.unknown == 0
    row = store.get_task("post")
    assert row.state == "succeeded"
    assert row.attempt == 1
    assert site_count(site_db, "fake post") == 1
    assert store.uncertain_effects("post") == []
    assert store.verify() == []


# ------------------------------------------- atomic end + confirmed checkpoint


def test_end_uncertain_effect_atomically_saves_confirmed_checkpoint(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.begin_uncertain_effect("t", token, "publish", details={"text": "fake post"})
    assert store.save_checkpoint("t", token, {"stage": "started"})

    assert store.end_uncertain_effect(
        "t", token, "publish", checkpoint={"publish_confirmed": True, "text": "fake post"}
    )
    assert store.uncertain_effects("t") == []
    assert store.load_checkpoint("t") == {
        "publish_confirmed": True,
        "text": "fake post",
    }
    assert store.verify() == []


def test_end_uncertain_effect_is_fenced_and_never_touches_checkpoint(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.end_uncertain_effect(
        "t", token + 99, "publish", checkpoint={"stale": True}
    ) is False
    assert store.load_checkpoint("t") == {}
    assert store.uncertain_effects("t") == []

    assert store.begin_uncertain_effect("t", token, "publish")
    assert store.save_checkpoint("t", token, {"confirmed": True})
    assert store.end_uncertain_effect(
        "t", token + 99, "publish", checkpoint={"stale": True}
    ) is False
    assert store.load_checkpoint("t") == {"confirmed": True}
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]

    assert store.end_uncertain_effect("t", token, "publish", checkpoint={"confirmed": True})
    assert store.load_checkpoint("t") == {"confirmed": True}
    assert store.uncertain_effects("t") == []


def test_end_uncertain_effect_requires_matching_open_marker(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    token = claim.fencing_token
    assert store.save_checkpoint("t", token, {"stage": "saved"})

    with pytest.raises(ValueError, match="effect name"):
        store.end_uncertain_effect("t", token, "")
    with pytest.raises(ValueError, match="effect name"):
        store.end_uncertain_effect("t", token, "   ")
    with pytest.raises(ValueError, match="no open uncertain effect"):
        store.end_uncertain_effect(
            "t", token, "publish", checkpoint={"publish_confirmed": True}
        )
    assert store.load_checkpoint("t") == {"stage": "saved"}
    assert store.uncertain_effects("t") == []

    assert store.begin_uncertain_effect("t", token, "publish")
    with pytest.raises(ValueError, match="no open uncertain effect"):
        store.end_uncertain_effect(
            "t", token, "pubish", checkpoint={"publish_confirmed": True}
        )
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]
    assert store.load_checkpoint("t") == {"stage": "saved"}
    assert not any(
        e["event"] == "uncertain_effect_end" for e in store.events(task_id="t")
    )

    # A stale token is still reported as fenced out, not as a missing marker.
    assert (
        store.end_uncertain_effect("t", token + 99, "publish", checkpoint={"stale": True})
        is False
    )
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]
    assert store.load_checkpoint("t") == {"stage": "saved"}

    assert store.end_uncertain_effect(
        "t", token, "publish", checkpoint={"publish_confirmed": True}
    )
    assert store.uncertain_effects("t") == []
    assert store.load_checkpoint("t") == {"publish_confirmed": True}
    assert store.verify() == []


def test_context_end_uncertain_effect_invalid_state_keeps_marker_open(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    ctx = ExecutionContext(
        task_id="t",
        task_type="noop",
        payload={},
        attempt=claim.attempt,
        runs=claim.runs,
        fencing_token=claim.fencing_token,
        idempotency_key="task:t",
        worker_id="w1",
        lease_ms=10_000,
        lease=LeaseState("t", claim.fencing_token),
        clock=store.clock,
        store=store,
    )
    ctx.begin_uncertain_effect("publish", {"text": "fake post"})
    cyclic: dict = {}
    cyclic["self"] = cyclic
    with pytest.raises(HandlerError):
        ctx.end_uncertain_effect("publish", cyclic)
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]
    assert store.load_checkpoint("t") == {}

    ctx.end_uncertain_effect("publish", {"publish_confirmed": True})
    assert store.uncertain_effects("t") == []
    assert store.load_checkpoint("t") == {"publish_confirmed": True}


def test_context_end_uncertain_effect_wrong_name_cannot_write_checkpoint(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    ctx = ExecutionContext(
        task_id="t",
        task_type="noop",
        payload={},
        attempt=claim.attempt,
        runs=claim.runs,
        fencing_token=claim.fencing_token,
        idempotency_key="task:t",
        worker_id="w1",
        lease_ms=10_000,
        lease=LeaseState("t", claim.fencing_token),
        clock=store.clock,
        store=store,
    )
    ctx.save_state({"stage": "draft"})
    ctx.begin_uncertain_effect("publish")
    with pytest.raises(HandlerError, match="no open uncertain effect"):
        ctx.end_uncertain_effect("pubish", {"publish_confirmed": True})
    assert ctx.state == {"stage": "draft"}
    assert store.load_checkpoint("t") == {"stage": "draft"}
    assert [e["effect"] for e in store.uncertain_effects("t")] == ["publish"]

    ctx.end_uncertain_effect("publish", {"publish_confirmed": True})
    assert ctx.state == {"publish_confirmed": True}
    assert store.load_checkpoint("t") == {"publish_confirmed": True}
    assert store.uncertain_effects("t") == []


def test_context_begin_uncertain_effect_invalid_name_raises_handler_error(store):
    store.add_task(spec("t"))
    claim = store.claim("w1")[0]
    ctx = ExecutionContext(
        task_id="t",
        task_type="noop",
        payload={},
        attempt=claim.attempt,
        runs=claim.runs,
        fencing_token=claim.fencing_token,
        idempotency_key="task:t",
        worker_id="w1",
        lease_ms=10_000,
        lease=LeaseState("t", claim.fencing_token),
        clock=store.clock,
        store=store,
    )
    for bad in ("", "   ", 123, None):
        with pytest.raises(HandlerError, match="effect name"):
            ctx.begin_uncertain_effect(bad)  # type: ignore[arg-type]
    assert store.uncertain_effects("t") == []
    assert store.load_checkpoint("t") == {}


# --------------------------------------------------- event log privacy canaries


def test_event_log_contains_structural_metadata_only(store, clock):
    canaries = [
        "CANARY-HANDLER-ERROR",
        "CANARY-UNCERTAIN-REASON",
        "CANARY-UNCERTAIN-DETAILS",
        "CANARY-APPROVAL-DETAILS",
        "CANARY-APPROVE-REASON",
        "CANARY-DENY-DETAILS",
        "CANARY-DENY-REASON",
        "CANARY-RESOLVE-REASON",
        "CANARY-CANCEL-REASON",
        "CANARY-REQUEUE-REASON",
        "CANARY-CHECKPOINT",
        "CANARY-EFFECT-DETAILS",
    ]

    def approval_then_fail(ctx):
        ctx.require_approval("publish", {"secret": "CANARY-APPROVAL-DETAILS"})
        ctx.save_state({"secret": "CANARY-CHECKPOINT"})
        ctx.begin_uncertain_effect("publish", {"secret": "CANARY-EFFECT-DETAILS"})
        raise HandlerError("CANARY-HANDLER-ERROR")

    def uncertain(_ctx):
        raise UncertainOutcome("CANARY-UNCERTAIN-REASON", {"secret": "CANARY-UNCERTAIN-DETAILS"})

    def wait_for_denial(ctx):
        ctx.require_approval("delete", {"secret": "CANARY-DENY-DETAILS"})
        return {"unreachable": True}

    registry = HandlerRegistry()
    registry.register("approval_then_fail", approval_then_fail)
    registry.register("uncertain", uncertain)
    registry.register("wait_for_denial", wait_for_denial)
    store.add_tasks(
        [
            spec("t1", "approval_then_fail"),
            spec("t2", "uncertain"),
            spec("t3", "wait_for_denial"),
        ]
    )

    # Handler error text, checkpoint and effect details stay on local rows and
    # never reach the event log.
    drain(store, registry, clock=clock)
    assert store.get_task("t1").state == "awaiting_approval"
    assert store.get_task("t2").state == "unknown"
    assert store.get_task("t3").state == "awaiting_approval"
    assert "CANARY-UNCERTAIN-REASON" in store.get_task("t2").error
    assert "CANARY-APPROVAL-DETAILS" in json.dumps(store.approvals("t1"))
    assert "CANARY-DENY-DETAILS" in json.dumps(store.approvals("t3"))

    assert store.approve("t1", "publish", reason="CANARY-APPROVE-REASON") is True
    assert "CANARY-APPROVE-REASON" in json.dumps(store.approvals("t1"))
    drain(store, registry, clock=clock)
    row1 = store.get_task("t1")
    assert row1.state == "unknown"
    assert "CANARY-HANDLER-ERROR" in row1.error
    assert store.load_checkpoint("t1") == {"secret": "CANARY-CHECKPOINT"}
    assert store.uncertain_effects("t1")[0]["details"] == {"secret": "CANARY-EFFECT-DETAILS"}

    assert store.resolve_unknown("t1", outcome="failed", reason="CANARY-RESOLVE-REASON") == "failed"
    assert store.get_task("t1").error == "CANARY-RESOLVE-REASON"
    assert store.requeue("t1", reason="CANARY-REQUEUE-REASON") == 1

    assert store.cancel("t2", reason="CANARY-CANCEL-REASON") == "cancelled"
    assert store.get_task("t2").error == "CANARY-CANCEL-REASON"

    assert store.deny("t3", "delete", reason="CANARY-DENY-REASON") is True
    assert "CANARY-DENY-REASON" in store.get_task("t3").error

    blob = json.dumps(store.events())
    for canary in canaries:
        assert canary not in blob, canary
    kinds = {e["event"] for e in store.events()}
    assert {
        "approval_requested",
        "approval_granted",
        "approval_denied",
        "outcome_unknown",
        "resolved",
        "cancelled",
        "requeued",
    } <= kinds
    assert store.verify() == []
