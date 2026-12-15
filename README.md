# CrashFlow

[![CI](https://github.com/ruslanudintsev-ai/CrashFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/ruslanudintsev-ai/CrashFlow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ruslanudintsev-ai/CrashFlow?include_prereleases&label=release)](https://github.com/ruslanudintsev-ai/CrashFlow/releases)
[![PyPI](https://img.shields.io/pypi/v/crashflow?include_prereleases&label=PyPI)](https://pypi.org/project/crashflow/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A fault-tolerant engine for executing graphs of dependent tasks on a pool of
independent worker processes, with automatic recovery when any of them dies.

* **Python 3.12**, **SQLite in WAL mode**, **no runtime dependencies** and no
  third-party orchestration framework — the engine is written from scratch in
  this repository.
* Atomic task assignment, leases, heartbeats and **fencing tokens**.
* Recovery after the forced termination of *any* process, with no coordinator
  and no leader: every worker reaps expired leases.
* Stable idempotency keys so a confirmed external operation is never applied
  twice — see the honest framing in [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md).
* Starvation-free priorities, cycle detection, cooperative cancellation,
  exponential backoff, an event log, and a CLI.
* Built for **independent AI agents**: durable checkpoints, human approval
  pauses, `unknown`-outcome parking instead of blind retries for non-idempotent
  actions, and process-isolated handlers that can be force-killed — see
  [`docs/INTEGRATION.md`](docs/INTEGRATION.md).

> **Not exactly-once.** CrashFlow gives at-least-once delivery plus fencing.
> Whether an external effect happens once depends on guarantees the *receiver*
> must provide; they are listed explicitly in
> [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md) §1. For ordinary sites without
> idempotency support, CrashFlow parks a task whose external outcome is unknown
> and waits for explicit reconciliation instead of repeating it.

---

## Quick start

```bash
python -m pip install crashflow==0.2.0a1   # or: pip install -e . from a clone

python -m crashflow init
python -m crashflow add --id a --type compute --payload '{"iterations": 5000}'
python -m crashflow add --id b --type noop --deps a
python -m crashflow run --once
python -m crashflow status
python -m crashflow events --task b
python -m crashflow verify
```

Start several workers and let them share the work:

```bash
for i in 1 2 3 4; do
  python -m crashflow run --worker-id "w$i" --threads 2 &
done
python -m crashflow wait --timeout-ms 60000
python -m crashflow stop            # ask every worker to exit gracefully
```

---

## See it recover

```bash
python scripts/demo.py
```

The script runs a real 5-task DAG on a real worker process, hard-kills that
process mid-task, and shows a second worker reap the expired lease and finish
the job. Below is the animation rendered by `python scripts/render_demo_gif.py`
(requires Pillow; it records a fresh real run of `scripts/demo.py`):

![CrashFlow crash recovery animation](docs/demo.gif)

And the static timeline from the event log of an actual run
(`python scripts/demo.py --svg docs/demo.svg`):

![CrashFlow crash recovery timeline](docs/demo.svg)

In the same run the external simulator ends with one effect, zero duplicate
effects and the ledger matching the effect (`customer-42: 100`), and
`verify()` returns `ok: true` with every task succeeded.

---

## One-command reproduction

```bash
bash scripts/repro.sh
```

This installs the package, runs the whole test suite, runs the real-process
crash tests, and then runs the chaos load test — 10 000 tasks on 16 concurrent
worker processes with random kills, lease expiry, duplicate submissions,
temporary database locks and external failures before and after the operation.
It writes `bench/out/report.json` and exits non-zero if any invariant is
violated.

Useful variations:

```bash
bash scripts/repro.sh --quick        # smaller load test (500 tasks, 6 processes)
bash scripts/repro.sh --tests-only   # skip the load test
python -m bench.loadtest --tasks 2000 --procs 8 --report /tmp/report.json
```

---

## Tests

```bash
python -m pytest                    # everything
python -m pytest -m "not slow"      # skip the in-suite chaos run
python -m pytest tests/test_crash_recovery.py   # real killed processes
python -m pytest --durations=10
```

| Suite | What it covers |
| --- | --- |
| `test_graph.py` | cycle detection, topological order, reachability |
| `test_store.py` | submission, dedupe, claiming, atomic assignment under a 20-thread race |
| `test_lease.py` | heartbeats, fencing of every write, reclaim, retry budgets |
| `test_retry.py` | backoff maths and failure paths |
| `test_dependencies.py` | fan-out/fan-in, blocking cones, `verify()` detectors |
| `test_cancel.py` | cancellation of pending/running/blocked/succeeded tasks, cascades |
| `test_priority.py` | ordering and the starvation bound |
| `test_external.py`, `test_external_http.py` | the simulator, its faults, and its HTTP front end |
| `test_worker.py` | handler execution, fencing, timeouts, shutdown |
| `test_persistence.py` | state survives reopening and a full restart |
| `test_contention.py` | temporary database locks, concurrent writers and claimers |
| `test_cli.py` | every subcommand and its exit codes |
| `test_crash_recovery.py` | real subprocesses killed hard; `crash_before_apply` / `crash_after_apply` |
| `test_load.py` | a scaled-down chaos run inside the suite |
| `test_demo.py` | the live demo: real kill, lease expiry, recovery, SVG timeline |
| `test_checkpoints_approvals.py` | checkpoint fencing/restore/cleanup, approval pause/approve/deny, privacy canary in events |
| `test_uncertain_effects.py` | open effect marker → `unknown` with no retries, explicit resolve outcomes |
| `test_isolated_handlers.py` | real child processes force-killed on timeout/cancel/lease loss, crash-after-publish, checkpoints, approvals |
| `test_agent_integration.py` | CLI end-to-end with a simulated browser agent and hard-killed workers |
| `test_ci_config.py` | the workflow files themselves: pytest jobs install the dev extra, package smoke tests, Trusted Publishing without stored tokens |

---

## Measured results

Full chaos run on the development machine (Windows, Python 3.12), reproduced by
`bash scripts/repro.sh`:

| | |
| --- | --- |
| Tasks submitted | 10 004 (10 000 work tasks + 4 deliberately hung) — the whole batch was submitted **twice**, the duplicate inserted 0 rows |
| Worker processes | 16, each with 2 threads, restarted as they were killed |
| Worker kills | 206 hard kills out of 206 attempts, 252 worker spawns |
| Database locks | 48 externally held `BEGIN IMMEDIATE` transactions out of 49 attempts |
| Elapsed | 187.4 s (≈ 53 tasks/s) |
| Outcome | 10 000 `succeeded`, 4 `failed` (the hung tasks, failed by their own `timeout_ms`), 0 pending, 0 running, 0 blocked |
| Recovery | 304 expired leases reclaimed, 528 lease losses observed, 177 completions and 3 failures fenced out, 419 retries scheduled |
| External effects | 2 000 applied, 2 000 expected, **0 duplicates**, 0 missing, 0 orphans, empty ledger drift |
| Injected external faults | 57 refused before the effect, 64 responses lost after the effect, 16 process kills before the effect, 14 after it, 122 duplicate-key calls |
| `verify()` | no invariant violations |

All 13 audit checks pass (`ok: true`): `no_lost_tasks`, `all_tasks_terminal`,
`no_unexpected_failures`, `store_invariants_hold`, `no_duplicate_effects`,
`no_missing_effects`, `no_orphan_effects`, `no_ledger_drift`,
`every_expected_effect_applied`, `ledger_matches_the_plan`,
`nothing_left_blocked`, plus `worker_kills_happened` and
`lock_injection_happened` — the last two fail the run if the chaos could not be
injected at all, so a pass is not vacuous.

The test suite is **372 tests**, all passing (`python -m pytest`, ≈ 150 s).
The same chaos harness runs on every push in GitHub Actions on
`ubuntu-latest`; its report is uploaded as the `loadtest-report` artifact.

---

## How it works, briefly

All coordination lives in one SQLite database in WAL mode, and every state
transition is a single conditional `UPDATE` inside a `BEGIN IMMEDIATE`
transaction:

1. A worker claims tasks by `UPDATE … WHERE state='pending' AND pending_deps=0`,
   taking a globally monotonic **fencing token** from a counter table.
2. It renews its **lease** from a heartbeat thread. A reaper — running in every
   worker — returns leases that expired to `pending`.
3. Every worker-originated write carries `WHERE fencing_token = ?`. A worker
   that lost its lease matches zero rows and discards its result, so a stale
   process can never corrupt state.
4. External operations use a key derived from the **task id**, not the attempt,
   so every retry and every post-crash re-execution presents the same key.

Full details: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

---

## Repository layout

```
crashflow/          the engine
tests/              automated tests (unit, integration, real-process crash tests)
bench/loadtest.py   the chaos load harness
docs/ARCHITECTURE.md
docs/INTEGRATION.md stable agent integration interface, checkpoints, approvals,
                    unknown outcomes, isolated handlers and privacy rules
docs/DEFECTS.md     defects found and fixed during development
docs/LIMITATIONS.md honest limitations and required receiver-side guarantees
docs/demo.svg       crash-recovery timeline rendered by scripts/demo.py
docs/demo.gif       animated crash-recovery demo rendered by scripts/render_demo_gif.py
scripts/repro.sh    one-command reproduction
scripts/demo.py     live crash-recovery demonstration
scripts/render_demo_gif.py  records a live run and renders the animated GIF
CHANGELOG.md        release notes
docs/RELEASING.md   versioning and PyPI Trusted Publishing setup
LICENSE             MIT
.github/workflows/  CI (tests, chaos load, package smoke test) and PyPI publish
```

---

## Documentation

* [Architecture](docs/ARCHITECTURE.md) — components, data model, claiming,
  leases and fencing, priorities, invariants, agent integration primitives.
* [Integration guide](docs/INTEGRATION.md) — stable handler API, checkpoints,
  human approvals, unknown external outcomes, isolated handlers, privacy rules.
* [Defects](docs/DEFECTS.md) — every defect found and fixed, each pinned by a
  test; plus design decisions and test-side corrections.
* [Limitations](docs/LIMITATIONS.md) — what is *not* guaranteed, the receiver
  contract required for effectively-once external effects, and what has not been
  tested.
* [Changelog](CHANGELOG.md) — release history.
* [Releasing](docs/RELEASING.md) — versioning, Trusted Publishing setup and the
  release checklist.

---

## License

[MIT](LICENSE) © 2026 Ruslan Udintsev and CrashFlow contributors.
