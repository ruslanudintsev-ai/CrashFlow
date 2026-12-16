# Changelog

All notable changes to CrashFlow are recorded here. Versions follow
[Semantic Versioning](https://semver.org/); pre-1.0 releases may still change
the CLI and storage schema between minor versions.

## [0.2.0-alpha.2] - 2026-12-16

Follow-up alpha for the independent audit of `0.2.0-alpha.1` (B1–B4 in
[`docs/DEFECTS.md`](docs/DEFECTS.md)). Prepared on `main`; publishing the
GitHub release `v0.2.0-alpha.2` triggers the Trusted Publishing workflow.
PEP 440 normalises the version to `0.2.0a2`; install with
`python -m pip install crashflow==0.2.0a2` once published.

### Fixed

- **Fenced approval decisions.** `approval_decision(..., fencing_token=...)`
  only returns a decision while the task is still `running` under that exact
  token. `ExecutionContext.require_approval()` and the isolated proxy pass
  their current token, so a stale worker whose lease was reclaimed after
  approval cannot resume and keep performing side effects; it falls through to
  the fenced `request_approval()` path and receives `LeaseLost` (an isolated
  child is killed).
- **Non-blocking isolated external proxy.** A child's proxied
  `ctx.call_external()` no longer blocks the parent executor loop: the external
  call runs in a daemon thread while the parent polls lease loss and child
  liveness every ~50 ms. Timeout, cancellation, lease loss or child exit kills
  the child and frees the executor slot even while the external call is still
  blocked; a late abandoned result is discarded. The parent thread itself
  cannot be force-killed, so receiver guarantees and uncertain-effect markers
  remain required for the external operation.
- **Strict uncertain-effect close.** `end_uncertain_effect()` validates the
  effect name, requires a matching open marker, and raises instead of
  returning `True` or writing a checkpoint when no marker matches. An invalid
  or non-serialisable checkpoint leaves `ctx.state`, the stored checkpoint and
  the open marker unchanged, both in-process and across the isolated protocol.
- **Effect-name validation parity.** `begin_uncertain_effect()` also rejects
  empty, whitespace or non-string names with `HandlerError` in-process and in
  isolated children (store: `ValueError`); the isolated proxy no longer
  stringifies a non-string name into an accepted marker name.
- **`Worker.run_once()` parity.** `run_once()` now runs heartbeat/timeout
  enforcement, cancellation/lease-loss polling and the reaper for the duration
  of the batch, so task timeouts, lease loss and isolated-child force-kills
  behave the same as under `run()`. It also tracks every task in a claimed
  batch before execution (so heartbeat renews every lease in the batch) and
  runs a reclaim pass before claiming, so an expired lease from a dead worker
  is recovered even when the call would otherwise return `0`.
- **Isolated cancellation kill path.** Cancellation observed while proxying
  `call_external()` is re-raised like lease loss instead of being sent back to
  the child as a catchable error, so the child is killed immediately;
  `ApprovalDenied` from `require_approval()` is still forwarded to the child.
- **Wheel smoke script cleanup on Windows.** `scripts/wheel_agent_smoke.py`
  closes its SQLite database before the temporary directory exits, so the
  package smoke check succeeds on Windows as well as POSIX.

### Quality

- 13 new regression tests (385 total) covering fenced approval decisions at
  store, in-process worker and isolated-child levels; external-call
  timeout/cancellation killing and executor release; `run_once()` timeout/kill,
  batch lease tracking and pre-claim reaping; missing-marker close behavior
  in-process, in the store and in an isolated child; and effect-name
  validation in-process and in an isolated child.

## [0.2.0-alpha.1] - 2026-12-15

Follow-up alpha for the independent `0.2.0-alpha` release audit (A1–A8 in
[`docs/DEFECTS.md`](docs/DEFECTS.md)). Published to PyPI as
[`0.2.0a1`](https://pypi.org/project/crashflow/0.2.0a1/) (PEP 440 normalises
`0.2.0-alpha.1`); install with `python -m pip install crashflow==0.2.0a1`.
The earlier `0.2.0a0` artifact on PyPI still contains the audit findings;
upgrade to `0.2.0a1`.

### Fixed

- **Approval content binding with omitted details.** Omitted `details`
  canonicalise to `{}` in-process, isolated and in the store, and
  `approval_decision()` always compares content (no wildcard for `None`).
- **Cancel racing approval/unknown transitions.** `request_approval()` and
  `mark_unknown()` let `cancel_requested` win (task becomes `cancelled`,
  dependents blocked); `approve()`/`deny()` validate task and approval states
  before changing either so a mismatch never commits a partial decision;
  `approve()` and `resolve_unknown()` clear `cancel_requested` and stale
  errors when returning to `pending`; `verify()` detects cancel-flagged
  `awaiting_approval`/`unknown` rows.
- **`requeue()` uncertain-effect safety.** Refuses `unknown` tasks and any
  target with an open uncertain-effect marker; refuses `running` targets
  unless explicit `force=True` / CLI `--force` is passed (with warnings about
  in-flight non-idempotent effects). Docstring and docs no longer present the
  stable idempotency key as general protection.
- **Fenced isolated-handler RPC stops the child.** A proxied store call fenced
  out marks the local lease lost and `_run_isolated()` re-raises `LeaseLost`
  to kill the child instead of letting it catch the error and continue.
- **Handler timeout survives transient store errors.** `_heartbeat_once()`
  marks the attempt timed out only after `store.fail()` succeeds, so a
  transient failure is retried on the next heartbeat.
- **Persisted reclaim counter on unknown parking.** `_park_unknown()` writes
  the incremented `reclaims` value in the same update as the event detail.
- **Empty checkpoints reported as present.** `status --task` uses row
  existence (`has_checkpoint`) instead of truthiness of the JSON value.
- **Documentation drift.** Isolated-handler docstring now describes the
  actual `python -c` launch; README test count updated.

### Quality

- 12 new regression tests (372 total), pinning each audit finding.

## [0.2.0-alpha] - 2026-12-15

Second public alpha: the first release containing the agent-integration
primitives (for WebHands and similar external agents) together with the
integration audit hardening. CrashFlow remains a generic engine with no
dependency on WebHands, browsers or LLMs. Published to PyPI as
[`0.2.0a0`](https://pypi.org/project/crashflow/0.2.0a0/) (PEP 440 normalises
`0.2.0-alpha`); install with `python -m pip install crashflow==0.2.0a0`.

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
- [`docs/INTEGRATION.md`](docs/INTEGRATION.md): stable integration interface,
  responsibility split, examples, guarantees, limitations and privacy rules.

### Fixed (integration audit)

- **Atomic marker close + confirmed checkpoint.** `end_uncertain_effect(effect,
  confirmed_state)` deletes the marker and upserts the confirmed checkpoint in
  one fenced transaction (also through the isolated-handler protocol). This
  closes the crash window between `end_uncertain_effect()` and a separate
  `save_state()`; a real child-process test kills the handler immediately
  after the atomic write and asserts the retry verifies the page and publishes
  exactly once.
- **Approval recovery can no longer overwrite a confirmed checkpoint.** The
  reference `approval_publish` handler verifies `publish_confirmed` and the
  external page before saving draft state; a hard crash right after publishing
  resumes as verified instead of reverting to draft and republishing.
- **Approval content binding.** Decisions apply only to the exact `(task_id,
  action)` and canonical JSON of `details`; changed content resets the request
  to `pending` for fresh human review, and the isolated proxy forwards details
  identically. Tested at store, in-process worker and isolated-child levels.
- **Event log privacy.** `outcome_unknown`, fail/retry/failed, resolved,
  cancelled, requeued and approval events now carry structural metadata only
  (fixed reason codes, action/effect names, counters). Handler error strings,
  `UncertainOutcome.details`, checkpoint/approval/effect details and operator
  reasons are never written to `events()`; canary tests cover every sink.

### Quality

- 58 new tests since `0.1.0-alpha` (360 total), including a simulated
  non-idempotent browser agent with real process kills, atomic-end crash
  recovery, approval content binding and event-log canary tests.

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

[0.2.0-alpha.2]: https://github.com/ruslanudintsev-ai/CrashFlow/releases/tag/v0.2.0-alpha.2
[0.2.0-alpha.1]: https://github.com/ruslanudintsev-ai/CrashFlow/releases/tag/v0.2.0-alpha.1
[0.2.0-alpha]: https://github.com/ruslanudintsev-ai/CrashFlow/releases/tag/v0.2.0-alpha
[0.1.0-alpha]: https://github.com/ruslanudintsev-ai/CrashFlow/releases/tag/v0.1.0-alpha
