"""A scaled-down version of ``bench/loadtest.py`` that runs inside the suite.

The full harness (10 000 tasks, 16 processes) lives in ``bench/`` and is run by
``scripts/repro.sh``; this module keeps a small but structurally identical chaos
run in CI so regressions in the recovery path are caught on every commit.
"""

from __future__ import annotations

import json
import subprocess
import sys

import pytest

from bench.loadtest import LoadTest, Options, expected_external_effects

pytestmark = pytest.mark.slow


def test_chaos_run_keeps_every_invariant(tmp_path):
    options = Options(
        tasks=240,
        procs=4,
        threads=2,
        batch=4,
        lease_ms=1_500,
        heartbeat_ms=300,
        reap_ms=200,
        poll_ms=10,
        kill_interval_s=0.5,
        kills_per_round=1,
        lock_interval_s=1.0,
        lock_hold_ms=80,
        seed=7,
        external_every=4,
        hang_tasks=2,
        fault_probability=0.08,
        timeout_s=420.0,
        workdir=tmp_path,
    )
    report = LoadTest(options).run()
    assert report["ok"], json.dumps(report, indent=2, default=str)
    assert report["checks"]["no_lost_tasks"]
    assert report["checks"]["no_duplicate_effects"]
    assert report["checks"]["store_invariants_hold"]
    assert report["checks"]["every_expected_effect_applied"]
    assert report["counts"]["total"] == report["tasks"]
    # The chaos must actually have happened, otherwise the test proves nothing.
    assert report["chaos"]["kills"] >= 1
    assert report["chaos"]["db_locks"] >= 1
    assert report["checks"]["worker_kills_happened"]
    assert report["checks"]["lock_injection_happened"]
    assert report["events"].get("lease_expired_reclaimed", 0) >= 1


def test_the_audit_fails_when_the_chaos_never_landed(tmp_path):
    """A run that could not inject its chaos must not report success.

    ``hold_lock()`` used to give up instantly when the worker pool already held
    the write lock, so a fast machine could finish a whole "chaos" run having
    injected a single lock — and pass.
    """
    options = Options(
        tasks=8,
        procs=1,
        threads=1,
        external_every=1_000,
        hang_tasks=0,
        workdir=tmp_path,
    )
    harness = LoadTest(options)
    specs = harness.prepare()
    harness.kill_attempts = 1
    harness.lock_attempts = 1
    report = harness.audit(specs, expected_external_effects(specs))
    assert report["checks"]["worker_kills_happened"] is False
    assert report["checks"]["lock_injection_happened"] is False
    assert report["ok"] is False


def test_loadtest_module_is_runnable_as_a_script(tmp_path):
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "bench.loadtest",
            "--tasks",
            "40",
            "--procs",
            "2",
            "--hang-tasks",
            "1",
            "--timeout-s",
            "240",
            "--workdir",
            str(tmp_path),
        ],
        cwd=str(__import__("pathlib").Path(__file__).resolve().parents[1]),
        capture_output=True,
        text=True,
        timeout=420,
    )
    assert proc.returncode == 0, proc.stderr[-4000:]
    report = json.loads(proc.stdout[proc.stdout.index("{") :])
    assert report["ok"] is True
