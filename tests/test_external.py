"""The external service simulator: idempotency, fencing, faults and audit."""

from __future__ import annotations

import random

import pytest

from crashflow.errors import ExternalUnavailable, StaleFencingToken
from crashflow.external import ExternalService


def test_first_call_applies_the_effect(ext_service):
    result = ext_service.apply(
        idempotency_key="k1", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 100},
    )
    assert result["duplicate"] is False
    assert result["applied"] is True
    assert result["balance"] == 100
    assert ext_service.effect_count("k1") == 1


def test_repeated_call_returns_the_stored_result_without_reapplying(ext_service):
    first = ext_service.apply(
        idempotency_key="k1", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 100},
    )
    second = ext_service.apply(
        idempotency_key="k1", fencing_token=2, operation="credit",
        params={"account": "alice", "amount": 100},
    )
    assert second["duplicate"] is True
    assert second["balance"] == first["balance"] == 100
    assert ext_service.effect_count("k1") == 1
    assert ext_service.audit()["ledger"] == {"alice": 100}
    assert ext_service.audit()["duplicate_calls"] == 1


def test_distinct_keys_are_distinct_effects(ext_service):
    for index in range(5):
        ext_service.apply(
            idempotency_key=f"k{index}", fencing_token=1, operation="credit",
            params={"account": "alice", "amount": 10},
        )
    assert ext_service.audit()["effects"] == 5
    assert ext_service.audit()["ledger"] == {"alice": 50}


def test_stale_fencing_token_is_rejected(ext_service):
    ext_service.apply(idempotency_key="k", fencing_token=5, operation="noop")
    with pytest.raises(StaleFencingToken) as excinfo:
        ext_service.apply(idempotency_key="k", fencing_token=3, operation="noop")
    assert excinfo.value.seen == 5
    assert ext_service.audit()["calls"]["stale"] == 1


def test_equal_and_higher_tokens_are_accepted(ext_service):
    ext_service.apply(idempotency_key="k", fencing_token=5, operation="noop")
    assert ext_service.apply(idempotency_key="k", fencing_token=5, operation="noop")["duplicate"]
    assert ext_service.apply(idempotency_key="k", fencing_token=9, operation="noop")["duplicate"]


def test_stale_token_on_a_fresh_key_is_accepted(ext_service):
    # A key with no history has nothing to compare against.
    assert ext_service.apply(idempotency_key="fresh", fencing_token=0, operation="noop")


def test_unsupported_operation_is_rejected(ext_service):
    with pytest.raises(ValueError):
        ext_service.apply(idempotency_key="k", fencing_token=1, operation="teleport")


def test_echo_and_noop_operations(ext_service):
    assert ext_service.apply(
        idempotency_key="e", fencing_token=1, operation="echo", params={"value": 42}
    )["echo"] == 42
    assert ext_service.apply(idempotency_key="n", fencing_token=1, operation="noop")["ok"] is True
    assert ext_service.audit()["effects"] == 2


def test_ledger_tracks_multiple_accounts_and_debits(ext_service):
    ext_service.apply(
        idempotency_key="a", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 100},
    )
    ext_service.apply(
        idempotency_key="b", fencing_token=1, operation="credit",
        params={"account": "bob", "amount": 40},
    )
    ext_service.apply(
        idempotency_key="c", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": -30},
    )
    audit = ext_service.audit()
    assert audit["ledger"] == {"alice": 70, "bob": 40}
    assert audit["ledger_drift"] == {}
    assert audit["duplicate_effects"] == 0


def test_audit_reports_a_clean_ledger(ext_service):
    for index in range(20):
        ext_service.apply(
            idempotency_key=f"k{index}", fencing_token=1, operation="credit",
            params={"account": "alice", "amount": 5},
        )
    audit = ext_service.audit()
    assert audit["operations"] == 20
    assert audit["effects"] == 20
    assert audit["duplicate_effects"] == 0
    assert audit["missing_effects"] == 0
    assert audit["ledger_drift"] == {}
    assert audit["calls"] == {"applied": 20}


def test_audit_can_actually_detect_a_double_application(ext_service):
    """The duplicate check must be a real detector, not a tautology.

    The effect log has no uniqueness constraint precisely so that a second
    application of the same key is observable. Here one is injected by hand,
    bypassing the idempotency path entirely.
    """
    ext_service.apply(
        idempotency_key="k", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 10},
    )
    ext_service.db.execute(
        "INSERT INTO effects(idempotency_key, operation, account, amount, applied_at)"
        " VALUES ('k', 'credit', 'alice', 10, 0)"
    )
    ext_service.db.execute("UPDATE ledgers SET balance = balance + 10 WHERE account = 'alice'")
    audit = ext_service.audit()
    assert audit["duplicate_effects"] == 1
    assert audit["operations"] == 1
    assert audit["effects"] == 2
    assert audit["ledger"] == {"alice": 20}
    assert audit["orphan_effects"] == 0


def test_audit_detects_an_effect_that_was_never_recorded(ext_service):
    ext_service.db.execute(
        "INSERT INTO effects(idempotency_key, operation, account, amount, applied_at)"
        " VALUES ('ghost', 'credit', 'alice', 10, 0)"
    )
    audit = ext_service.audit()
    assert audit["orphan_effects"] == 1
    assert audit["operations"] == 0


# ------------------------------------------------------------------- fault rules


def test_unavailable_before_apply_leaves_no_effect(ext_service):
    ext_service.set_fault("credit", "unavailable_before_apply", remaining=1)
    with pytest.raises(ExternalUnavailable):
        ext_service.apply(
            idempotency_key="k", fencing_token=1, operation="credit",
            params={"account": "alice", "amount": 100},
        )
    assert ext_service.effect_count("k") == 0
    assert ext_service.audit()["operations"] == 0
    # The rule was consumed; the retry now succeeds.
    result = ext_service.apply(
        idempotency_key="k", fencing_token=2, operation="credit",
        params={"account": "alice", "amount": 100},
    )
    assert result["duplicate"] is False
    assert ext_service.effect_count("k") == 1


def test_error_after_apply_commits_then_loses_the_response(ext_service):
    ext_service.set_fault("credit", "error_after_apply", remaining=1)
    with pytest.raises(ExternalUnavailable):
        ext_service.apply(
            idempotency_key="k", fencing_token=1, operation="credit",
            params={"account": "alice", "amount": 100},
        )
    # The effect is durable even though the caller never learned the outcome.
    assert ext_service.effect_count("k") == 1
    retry = ext_service.apply(
        idempotency_key="k", fencing_token=2, operation="credit",
        params={"account": "alice", "amount": 100},
    )
    assert retry["duplicate"] is True
    assert retry["balance"] == 100
    audit = ext_service.audit()
    assert audit["effects"] == 1
    assert audit["duplicate_effects"] == 0
    assert audit["ledger_drift"] == {}


def test_error_after_apply_on_a_duplicate_still_raises(ext_service):
    ext_service.apply(idempotency_key="k", fencing_token=1, operation="noop")
    ext_service.set_fault("noop", "error_after_apply", remaining=1)
    with pytest.raises(ExternalUnavailable):
        ext_service.apply(idempotency_key="k", fencing_token=2, operation="noop")
    assert ext_service.effect_count("k") == 1


def test_fault_rule_is_exhausted_and_removed(ext_service):
    ext_service.set_fault("noop", "unavailable_before_apply", remaining=2)
    for _ in range(2):
        with pytest.raises(ExternalUnavailable):
            ext_service.apply(idempotency_key="k", fencing_token=1, operation="noop")
    assert ext_service.apply(idempotency_key="k", fencing_token=1, operation="noop")["ok"]


def test_unlimited_fault_rule_keeps_firing(ext_service):
    ext_service.set_fault("noop", "unavailable_before_apply")
    for index in range(5):
        with pytest.raises(ExternalUnavailable):
            ext_service.apply(idempotency_key=f"k{index}", fencing_token=1, operation="noop")


def test_probabilistic_fault_fires_only_sometimes(ext_path):
    service = ExternalService(ext_path, rng=random.Random(7))
    try:
        service.set_fault("noop", "unavailable_before_apply", probability=0.5)
        failures = 0
        for index in range(60):
            try:
                service.apply(idempotency_key=f"k{index}", fencing_token=1, operation="noop")
            except ExternalUnavailable:
                failures += 1
        assert 0 < failures < 60
    finally:
        service.close()


def test_clear_faults(ext_service):
    ext_service.set_fault("noop", "unavailable_before_apply")
    ext_service.clear_faults()
    assert ext_service.apply(idempotency_key="k", fencing_token=1, operation="noop")["ok"]


def test_fault_rules_are_per_operation(ext_service):
    ext_service.set_fault("credit", "unavailable_before_apply")
    assert ext_service.apply(idempotency_key="n", fencing_token=1, operation="noop")["ok"]
    with pytest.raises(ExternalUnavailable):
        ext_service.apply(idempotency_key="c", fencing_token=1, operation="credit")


def test_several_fault_modes_can_be_armed_for_one_operation(ext_path):
    """A load test needs failures before *and* after the effect at once."""
    service = ExternalService(ext_path, rng=random.Random(11))
    try:
        service.set_fault("credit", "unavailable_before_apply", probability=0.5)
        service.set_fault("credit", "error_after_apply", probability=0.5)
        outcomes = {"applied": 0, "unavailable": 0, "response_lost": 0}
        for index in range(60):
            try:
                service.apply(
                    idempotency_key=f"k{index}", fencing_token=1, operation="credit",
                    params={"account": "alice", "amount": 1},
                )
                outcomes["applied"] += 1
            except ExternalUnavailable:
                outcomes["unavailable"] += 1
        calls = service.audit()["calls"]
        outcomes["response_lost"] = calls.get("response_lost", 0)
        assert outcomes["unavailable"] > 0
        assert outcomes["response_lost"] > 0
        assert outcomes["applied"] > 0
        assert service.audit()["duplicate_effects"] == 0
    finally:
        service.close()


def test_rearming_a_fault_mode_replaces_only_that_mode(ext_service):
    ext_service.set_fault("noop", "unavailable_before_apply", remaining=1)
    ext_service.set_fault("noop", "error_after_apply", remaining=1)
    # Re-arming one mode must not disturb the other: there is still exactly one
    # rule per mode, and each fires exactly once.
    ext_service.set_fault("noop", "unavailable_before_apply", remaining=1)
    for _ in range(2):
        with pytest.raises(ExternalUnavailable):
            ext_service.apply(idempotency_key="k", fencing_token=1, operation="noop")
    assert ext_service.apply(idempotency_key="k", fencing_token=1, operation="noop")["ok"]


def test_invalid_fault_configuration(ext_service):
    with pytest.raises(ValueError):
        ext_service.set_fault("noop", "explode")
    with pytest.raises(ValueError):
        ext_service.set_fault("noop", "unavailable_before_apply", probability=0.0)
    with pytest.raises(ValueError):
        ext_service.set_fault("noop", "unavailable_before_apply", probability=1.5)


def test_keys_and_effect_count(ext_service):
    ext_service.apply(idempotency_key="b", fencing_token=1, operation="noop")
    ext_service.apply(idempotency_key="a", fencing_token=1, operation="noop")
    assert list(ext_service.keys()) == ["a", "b"]
    assert ext_service.effect_count("missing") == 0


def test_state_survives_reopening_the_service(ext_path):
    first = ExternalService(ext_path)
    first.apply(
        idempotency_key="k", fencing_token=1, operation="credit",
        params={"account": "alice", "amount": 25},
    )
    first.close()

    second = ExternalService(ext_path)
    try:
        result = second.apply(
            idempotency_key="k", fencing_token=2, operation="credit",
            params={"account": "alice", "amount": 25},
        )
        assert result["duplicate"] is True
        assert second.audit()["ledger"] == {"alice": 25}
        assert second.audit()["effects"] == 1
    finally:
        second.close()
