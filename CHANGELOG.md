# Changelog

All notable changes to CrashFlow are recorded here. Versions follow
[Semantic Versioning](https://semver.org/); pre-1.0 releases may still change
the CLI and storage schema between minor versions.

## [Unreleased]

Agent integration foundation: CrashFlow remains a generic engine with no
dependency on WebHands, browsers or LLMs, but now exposes the primitives an
independent AI agent needs to perform non-idempotent actions safely.

### Added

- **Durable checkpoints** (`ctx.state`, `ctx.save_state()`): fenced
  intermediate state stored in the new `checkpoints` table, restored on the
  next claim after retries, crash reclaims, approval resumes and unknown
  resolution; cleared on terminal states, denial, cancel and `requeue`.
- **Uncertain external outcomes**: `ctx.begin_uncertain_effect` /
  `ctx.end_uncertain_effect`, `UncertainOutcome`, the `unknown` task state and
  `resolve_unknown` (`succeeded` / `failed` / `retry`, CLI `resolve`). An open
  marker at fail, timeout, lease expiry or release parks the task as `unknown`
  with no automatic retry instead of repeating a non-idempotent action.
- **Human approval pauses**: `ctx.require_approval`, `ApprovalPending`,
  `ApprovalDenied`, the `awaiting_approval` state, `store.approve`/`deny`
  (CLI `approve`/`deny`). Waiting tasks hold no lease and no worker slot;
  approval resumes with the checkpoint, denial cancels and blocks dependents.
- **Process-isolated handlers**: `HandlerRegistry.register_isolated` and
  `crashflow run --isolated-handler TYPE=module:function` run handlers in a
  child process (`crashflow.isolate`) and force-kill them on timeout,
  cancellation or lease loss. Fencing still only guards task-state writes;
  external actions are handled by markers and verification.
- Schema v2 additive migration (v1 databases upgrade in place); `verify()`
  checks `awaiting_approval_without_request` and `stale_lease`; CLI
  `status --task` reports checkpoint presence, approvals and uncertain effects;
  public exports in `crashflow/__init__.py`.
- Privacy: event log stores effect/action names only and never checkpoint,
  approval or effect details; terminal transitions clear all handler data.
- [`docs/INTEGRATION.md`](docs/INTEGRATION.md): stable integration interface,
  responsibility split, examples, guarantees, limitations and privacy rules.
- 49 new tests (350 total) including a simulated non-idempotent browser agent
  with real process kills, orphan/force-kill checks and CLI round trips.

## [0.1.0-alpha] - 2026-12-15

First public alpha release. Published to PyPI as
[`0.1.0a0`](https://pypi.org/project/crashflow/0.1.0a0/) (PEP 440 normalises
`0.1.0-alpha`); install with `python -m pip install crashflow==0.1.0a0`.

### Engine

- SQLite WAL task store: atomic claiming with `BEGIN IMMEDIATE`, globally
  monotonic fencing tokens on every worker write, leases renewed by heartbeat,
  reaping of expired leases by every worker, independent attempt and reclaim
  budgets, exponential backoff with jitter.
- DAG dependencies with cycle detection, fan-out/fan-in, priority aging with a
  starvation bound, and dead-dependency propagation (`failed` / `cancelled` /
  `blocked` dependencies block their downstream cone instead of wedging it).
- Cooperative cancellation (pending, running, cascades), requeue,
  `add_dependency`, and `verify()` invariant detectors.
- At-least-once delivery plus fencing; external effects through a separate
  SQLite-backed simulator with stable idempotency keys, per-operation fault
  injection (before/after the effect) and an audit endpoint. Does not claim
  exactly-once for arbitrary services; receiver guarantees are in
  [`docs/LIMITATIONS.md`](docs/LIMITATIONS.md).
- CLI: `init`, `add`, `submit`, `run`, `stop`, `status`, `events`, `cancel`,
  `requeue`, `verify`, `wait`, `simulator`; event log; graceful stop requests.

### Quality

- 301 automated tests including real-process crash tests and a scaled chaos run.
- `bench/loadtest.py`: 10 000 tasks on 16 worker processes with random hard
  kills, lease expiry, duplicate submissions, lock injection and external
  faults, 13 audit checks.
- GitHub Actions matrix (Linux/macOS/Windows, Python 3.12/3.13) plus a chaos
  load job and a `package` job that builds the sdist and wheel and smoke-tests
  both in clean virtualenvs.
- `.github/workflows/publish.yml`: PyPI Trusted Publishing (OIDC, no stored
  token) on release, with a tag/version consistency check; setup in
  [`docs/RELEASING.md`](docs/RELEASING.md).
- `scripts/demo.py`: live crash-recovery demonstration, with an SVG timeline
  rendered from the real event log.
- `scripts/render_demo_gif.py`: records a real run of `scripts/demo.py` and
  renders the animated crash-recovery GIF embedded in the README.
- Independent adversarial audit D1–D27 recorded in
  [`docs/DEFECTS.md`](docs/DEFECTS.md), each defect pinned by a regression test.

[0.1.0-alpha]: https://github.com/ruslanudintsev-ai/CrashFlow/releases/tag/v0.1.0-alpha
