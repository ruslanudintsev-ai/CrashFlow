# Defects and audit findings

Sections 1–4 list defects that were actually observed during development,
reproduced, and fixed. Each one is pinned by a test that fails without the fix.
Section 5 records findings from the independent `0.2.0-alpha` release audit —
those were reproduced against the published release code and were **not fixed
in the published `0.2.0-alpha`**. They are fixed on `main` and included in
`0.2.0-alpha.1` (`0.2.0a1` on PyPI); each entry records its regression test.
The `0.2.0a0` artifact on PyPI still contains the audit findings.

Section 6 records findings from the independent audit of the published
`0.2.0-alpha.1` artifact. They were reproduced against that code and are fixed
on `main` for `0.2.0-alpha.2` (`0.2.0a2` once published); each entry records
its regression test. The published `0.2.0a1` artifact still contains them.

Section 7 records findings from the self-audit of PR #5 (the
`0.2.0-alpha.2` changes before publication). They were reproduced against the
PR branch, fixed in the same release, and each entry records its test.

Section 3 lists design decisions that were made *up front* to avoid a class of
defect — they are not included above, because nothing was ever broken by them.

---

## 1. Engine defects

### D1 — `verify()` reported a false `stale_fencing_token` for succeeded tasks

After a completely normal run, `crashflow verify` reported invariant violations
for tasks that had finished successfully.

`TaskStore.complete()` left `fencing_token` set on the row, so the invariant "a
fencing token exists only while a lease exists" was violated by every successful
task. `complete()` now clears `fencing_token`, `owner` and `lease_expires_at` in
the same `UPDATE` that sets `state='succeeded'`.

Pinned by `tests/test_dependencies.py::test_verify_is_clean_after_a_normal_run`.

### D2 — Re-submitting an identical task after execution raised `DuplicateTask`

Submitting the same spec twice — the normal idempotent re-submission pattern —
failed once the task had run.

`claim()` overwrote the user-configured `lease_ms` column with the duration
actually granted, so the equivalence check saw a spec that no longer matched the
submitted one and concluded the definitions conflicted. Fixed by introducing a
separate `granted_lease_ms` column: `claim()` writes only `granted_lease_ms`,
`heartbeat()` renews with `COALESCE(granted_lease_ms, lease_ms, :default)`, and
`lease_ms` is never mutated.

Pinned by `tests/test_store.py` (spec-equivalence tests) and
`tests/test_persistence.py::test_tasks_and_dependencies_survive_reopen`.

### D3 — `cancel(cascade=True)` did nothing when the root had already succeeded

Cancelling a succeeded task with `--cascade` left the whole downstream cone
running, because `cancel()` returned early for any terminal root before
computing transitive dependents. Rewritten so that a succeeded root is not
itself cancelled but its unfinished downstream cone still is — and dependents
that already succeeded are never touched.

Pinned by `tests/test_cancel.py::test_cascade_cancels_the_whole_cone` and
`::test_cascade_leaves_finished_dependents_alone`.

### D4 — Cycle reporting walked the wrong edge direction

`CycleDetected.cycle` was a closed walk in the *dependents* direction, so
consecutive pairs in the reported cycle were not real edges: a user following
the message would look for a dependency that does not exist. `_extract_cycle`
now walks the dependency direction. Every node remaining after Kahn's algorithm
has at least one remaining dependency, so the walk cannot dead-end.

Pinned by `tests/test_graph.py::test_cycle_reported_is_a_real_closed_walk`.

### D5 — `run_once()` never counted what it claimed

`stats.claimed` stayed 0 after draining a graph with `run_once()`, while `run()`
counted correctly. Fixed by incrementing `stats.claimed` in the `run_once()`
claim loop.

Pinned by `tests/test_worker.py::test_worker_drains_a_dag`.

### D6 — A worker restricted to some task types could never exit with `--once`

`crashflow run --once --types compute` hung forever whenever any task of
another type was still pending: the claim loop decided idleness with
`store.is_idle()`, which counts *all* pending and running tasks, including work
the worker can never claim, so its exit condition was unreachable.

Fixed by `TaskStore.is_idle(types=...)`, which scopes the check to the types the
worker accepts; the claim loop passes its own filter.

Pinned by
`tests/test_worker.py::test_stop_when_idle_ignores_task_types_the_worker_cannot_claim`,
`tests/test_worker.py::test_is_idle_can_be_scoped_to_task_types`,
`tests/test_cli.py::test_run_with_a_type_filter_ignores_other_types`.

### D7 — `Database.initialize()` failed on a fresh database

`TypeError: _set_wal() missing 1 required positional argument`. `_with_retry`
calls its callable with no arguments, but the inner `_set_wal(conn)` expected
one. `_set_wal()` now takes no arguments and delegates to the new public
`Database.set_journal_mode()`.

Pinned by every test that opens a database.

### D8 — Batch insertion referenced a column that does not exist

`sqlite3.OperationalError: no such column: delay_ms` on the first `add_tasks()`
call: `_insert_chunk`'s `SELECT` referenced `delay_ms`, which is a
submission-time hint and is not a stored column. Removed from the `SELECT` and
from the equivalence comparison.

Pinned by every test that submits tasks.

### D9 — The external audit could not actually detect a double application

`audit()["duplicate_effects"]` was always 0 — not because the engine was
correct, but because the check was vacuous: `effects.idempotency_key` carried a
`UNIQUE` constraint, so a second application of the same key was structurally
impossible and the audit compared a number against something that could never be
non-zero.

`effects` is now an append-only log with a plain index. Idempotency is still
enforced by the `operations` primary key, committed in the same transaction as
the effect, so the guarantee is unchanged — but a double application has become
*observable*. Added `orphan_effects` to catch an effect that was never recorded
as an operation, and wired both checks into `crashflow verify`.

Pinned by `tests/test_external.py::test_audit_can_actually_detect_a_double_application`
and `::test_audit_detects_an_effect_that_was_never_recorded`.

### D10 — A cancelled task could become permanently unclaimable *(found in the self-audit)*

This was the most serious defect found: a task could end up in a state where
nothing would ever move it again, which is precisely the "infinitely hung task"
the specification forbids.

`cancel()` flags a *running* task with `cancel_requested = 1`, and `claim()`
deliberately skips flagged rows. But two paths moved a flagged task back to
`pending` **without** clearing the flag:

* `fail()` — the handler raised after the cancellation was requested, so the
  task was scheduled for retry;
* `release()` — the worker shut down gracefully while the task was flagged.

The result was a `pending` task that `claim()` would never take, that
`reclaim_expired()` would never touch (it only looks at `running` rows), and
that made `is_idle()` false forever — so `crashflow wait` and `--once` workers
hung indefinitely.

Fixed in all three places that can leave the queue:

* `fail()` and `release()` now honour the flag and transition the task to
  `cancelled` instead of returning it to `pending`;
* `complete()` refuses a flagged task, so a late handler result can no longer
  resurrect a cancelled task as `succeeded` — cancellation is now deterministic
  rather than dependent on heartbeat timing;
* `verify()` gained a `pending_with_cancel_flag` detector, so this state can
  never exist silently again.

Pinned by `tests/test_cancel.py::test_a_failing_cancelled_task_is_cancelled_not_requeued`,
`::test_releasing_a_cancelled_task_during_shutdown_cancels_it`,
`::test_a_late_result_cannot_resurrect_a_cancelled_task`,
`::test_verify_detects_a_pending_task_that_can_never_be_claimed`.

### D11 — Only one fault rule per operation, so the load test silently skipped half its faults

The chaos harness armed four failure modes on the `credit` operation, but
`fault_rules` was keyed by `operation` alone, so each `set_fault()` overwrote
the previous one and only the last (`crash_after_apply`) ever fired. The
"failure *before* the external operation" path was therefore never exercised in
the load test — the run still passed, which is exactly what makes this kind of
defect dangerous.

`fault_rules` is now keyed by `(operation, mode)` and `_consume_fault()` rolls
each armed mode independently. The published chaos run shows all four firing:
57 refusals before the effect, 64 lost responses after it, 16 process kills
before the effect and 14 after it — with zero duplicate effects.

Pinned by `tests/test_external.py::test_several_fault_modes_can_be_armed_for_one_operation`
and `::test_rearming_a_fault_mode_replaces_only_that_mode`.

### D15 — The schema seed referenced a column that does not exist

While reformatting `_SEED` for the line-length lint rule, the `counters` seed
statement was rewritten as `ON CONFLICT(key)`, but `counters` is keyed by
`name`. Every fresh database failed to initialise with
`sqlite3.OperationalError: no such column: key`.

Found by re-running the whole suite after the lint pass — the change had never
been committed, so no released revision contains it, but it is recorded because
"the formatter touched it and the tests still pass" is not a safe assumption:
the full suite was re-run specifically to check that assumption.

Pinned by every test that opens a database.

### D16 — A worker-side lease pre-check suppressed the fencing evidence

The self-audit that produced D10 also added a defensive check in
`Worker._execute`: if the in-memory lease reported `lost` or `cancel_requested`
when the handler returned, the worker skipped `store.complete()` entirely.

That is wrong twice over. It trusts a local view that can be stale (an operator
may have requeued the task, clearing the flag), and — more importantly — it
removes the only record that a late completion was rejected:
`tests/test_worker.py::test_a_timed_out_handler_cannot_complete_the_task_later`
expects a `completion_fenced_out` event after a handler timeout, and got none.

The pre-check is gone. The worker always attempts the write and lets the
transaction decide, because only the write can distinguish "lease lost" from
"cancelled" and only it leaves an audit trail.

Pinned by `tests/test_worker.py::test_a_timed_out_handler_cannot_complete_the_task_later`
and `::test_worker_acknowledges_a_cancellation`.

### D19 — A task could be scheduled on top of a dead dependency and wedge in `pending`

Found by an adversarial probe of the specification's edge cases. A task whose
dependency is already `failed`, `cancelled` or `blocked` can never become
runnable: `claim()` only takes `pending_deps = 0` rows, and the dead dependency
will never succeed. Yet three user-facing paths created exactly that row:

* `add_tasks()` inserted a new task depending on a dead task as `pending` with
  `pending_deps > 0` — unclaimable, never `blocked`, invisible to `verify()`;
  the same happened transitively for a same-batch chain hanging off a dead
  dependency;
* `add_dependency()` attached a pending task to a dead task with the same
  result;
* `requeue()` reset a blocked task (and its cone) back to `pending` even when
  the dependency that blocked it was still `failed` or `cancelled`.

In all three cases the task hung forever and `is_idle()` stayed false, so
`crashflow wait` and `--once` workers never returned — the "infinitely hung
task" the specification forbids.

Fixed by making "dead dependency ⇒ `blocked`" an invariant enforced in the
same transaction as the write: `_insert_chunk()` computes dead dependencies
over the chunk to a fixpoint and inserts such tasks as `blocked` with a
`blocked` event; `add_dependency()` calls a new `_block_task()`, which also
blocks the downstream cone; `requeue()` re-blocks any reset target that still
has a dead dependency. `verify()` gained a `pending_with_dead_dependency`
detector so the state can never exist silently again.

Pinned by `tests/test_dependencies.py::test_a_new_task_depending_on_a_dead_task_is_born_blocked`,
`::test_a_same_batch_chain_on_top_of_a_dead_task_is_born_blocked`,
`::test_add_dependency_on_a_dead_task_blocks_the_task_and_its_dependents`,
`::test_requeue_keeps_a_task_blocked_while_its_dependency_is_still_failed`,
`::test_verify_detects_a_pending_task_with_a_dead_dependency`.

### D20 — `add_dependency()` accepted a running or finished task

The same probe showed that adding an edge to a task that is not `pending`
succeeded silently and produced a stored state no scheduler can honour: a
`succeeded` task depending on a pending task made `verify()` report
`ran_with_unmet_dependency`, and a running task could gain a dependency it never
waited for. `add_dependency()` now raises `InvalidTask` unless the dependent
task is `pending`.

Pinned by `tests/test_store.py::test_add_dependency_rejects_a_task_that_is_not_pending`
and `tests/test_dependencies.py::test_add_dependency_on_a_succeeded_task_leaves_the_task_runnable`.

### D21 — A handler returning a non-serialisable value left the task `running` until it burned through its reclaim budget

The claim path validates everything a task is given, but nothing validated what
a handler gives back. `store.complete()` serialises the result with
`json.dumps(..., sort_keys=True)`, which raises `ValueError` on a circular
structure and `TypeError` on a dict whose keys cannot be ordered (`{1: ..., "two": ...}`).
That exception escaped `Worker._execute()` after the `try` that maps handler
errors, so:

* under `run()` the executor thread logged nothing, the task stayed `running`
  and was eventually reclaimed by lease expiry — repeating the handler until
  `max_reclaims` was exhausted and failing with the misleading "lease expired
  too many times";
* under `run_once()` the exception leaked to the caller.

The completion call is now wrapped: `(TypeError, ValueError, RecursionError)`
from `store.complete()` fails the task through the normal `store.fail()` path
with `result is not JSON-serialisable: ...`, so it retries and fails on its
real attempt budget and never sits `running`.

Pinned by `tests/test_worker.py::test_a_non_serialisable_result_fails_the_task_instead_of_wedging_it`,
`::test_a_result_whose_keys_cannot_be_sorted_fails_cleanly` and
`::test_a_non_serialisable_result_uses_the_normal_retry_budget`.

### D22 — `TaskSpec` accepted malformed payloads, dependencies and limits

The dataclass only checked that ids were non-empty. `payload=5`, `[1, 2]` or
`("a", 1)` crashed later inside `json.dumps` with a raw `TypeError`; `deps="bc"`
was silently split into `("b", "c")`; a non-string `type` or string limits such
as `max_attempts="3"` were stored and only surfaced as odd SQL behaviour.
`TaskSpec.__post_init__` now validates each field up front and raises
`ValueError`: payload must be a JSON object (or `None`, normalised to `{}`),
`deps` must be a sequence of non-empty strings (not a `str`) with duplicates
removed, `id`/`type` must be non-empty strings, and the four limits must be
integers in range.

Pinned by `tests/test_store.py::test_task_spec_rejects_a_payload_that_is_not_an_object`,
`::test_task_spec_rejects_malformed_deps_and_type` and
`::test_task_spec_rejects_non_integer_limits`.

### D23 — `submit` and `add` leaked tracebacks on malformed input

`TaskSpec.from_json()` raised `KeyError` for a line missing `id` and
`TypeError` for a JSON line that was not an object (e.g. `[]`), neither of
which `main()` catches, so `crashflow submit` printed a traceback instead of a
clean error. `from_json()` now converts every malformed shape into a
`ValueError` with a readable message, and `cmd_submit()` prefixes parse errors
with `line N:` so a bad line in a large file can be found. The CLI's `add
--payload 5` path, which previously produced the raw `TypeError` from D22, now
exits 2 with `error: payload must be a JSON object`.

Pinned by `tests/test_store.py::test_from_json_reports_a_malformed_spec_as_a_value_error`,
`tests/test_cli.py::test_add_rejects_a_non_object_payload_with_a_clean_error`
and `::test_submit_reports_a_bad_line_with_its_line_number`.

### D24 — A stale handler could un-track the next attempt of the same task

`Worker._untrack(task_id, ...)` removed the in-flight entry by id alone. If a
handler from an earlier attempt was still running when the same worker claimed
the task again (after a `requeue()`, or after the heartbeat timed it out and a
reclaim handed it back), the old handler's `finally` popped the *new* attempt's
tracking entry. From then on that attempt got no lease renewal, no cancellation
observation and no timeout enforcement from this worker — the task could be
reclaimed again while the handler was still healthy, wasting attempts. The
same race existed even without a second claim: `_untrack` could drop an entry
that had already been replaced.

`_untrack()` now removes the entry only if it is the same `_Inflight` object
(`is inflight`), so a stale attempt can never remove a newer one's bookkeeping.

Pinned by `tests/test_worker.py::test_a_stale_handler_cannot_untrack_the_next_attempt`.

### D25 — `verify` created missing databases and reported `ok: true`

`crashflow verify --db typo.db` opened the task store through `_open_store()`,
which initialises the schema when the file is absent: a mistyped path produced a
brand-new empty database and the command exited 0 with
`"task_store_problems": []`, `"ok": true`. The same happened with
`--external` pointing at a path that did not exist: `ExternalService` created an
empty simulator database and its audit was clean. A verification command that
answers "clean" about a store it just invented is worse than no verification.

`cmd_verify()` now checks for both files up front and reports
`task_db_missing` / `external_db_missing` as problems (`ok: false`, exit 1)
without creating anything. Real stores are opened with `create=False`.

Pinned by `tests/test_cli.py::test_verify_does_not_create_a_missing_task_store`
and `::test_verify_does_not_create_a_missing_external_store`.

### D26 — A stale heartbeat verdict aborted the fresh attempt of a re-claimed task *(found by a CI flake)*

`Worker._heartbeat_once()` marked a lost lease by looking the task up in
`inflight` *after* the database call returned. If the task was requeued and
re-claimed by the same worker while that heartbeat was in flight, the lookup
found the fresh attempt and marked its lease lost. The new handler then failed
`ctx.check()` with `LeaseLost`, returned without writing anything, and the task
sat `running` until its lease expired. The mirrored `cancelled` loop had the
same defect and could acknowledge cancellation against the fresh token.

The verdict is now applied to the `_Inflight` objects that were actually in the
heartbeat snapshot, matched by task id, never to whatever is tracked under that
id afterwards.

Pinned by `tests/test_worker.py::test_a_stale_heartbeat_cannot_abort_the_next_attempt`,
which holds the heartbeat inside `store.heartbeat()` while the task is requeued
and re-claimed, then lets the stale verdict land.

### D27 — The executor queue carried task ids, so a queued attempt could be replaced by a newer claim *(found while auditing D26)*

The executor queue held `claim.id` and `_executor_loop()` resolved the current
`_Inflight` from the tracking map when it dequeued. When a task was requeued
while earlier handlers were still running, overwriting `inflight[id]` kept the
map small enough for the claim loop to consider a slot free even though both
executors were busy. Two claims of the same task could therefore wait in the
queue behind them; when they ran, both resolved to the newest `_Inflight` — the
newer attempt executed twice and the older queued attempt never executed at
all.

`_track()` now returns the `_Inflight` it stores, and the queue carries that
object; `_executor_loop()` executes exactly what was queued, and `run_once()`
executes the object it just tracked. Each claimed attempt runs once with its
own lease state.

Pinned by `tests/test_worker.py::test_each_claimed_attempt_is_executed_once_across_requeues`,
which blocks both executors, requeues the task twice more so two attempts sit
in the queue, and asserts all four claim tokens execute exactly once.

---

## 2. CLI, CI and harness defects

### D12 — Shared options were rejected before the subcommand

`crashflow --db X init` failed with `argument command: invalid choice`, because
the shared options were attached only to the subparsers: a subparser default
then clobbered any value parsed at the top level. Fixed with
`argparse.SUPPRESS` defaults on both the top-level parser and every subparser,
plus `_COMMON_DEFAULTS` applied in `main()`.

Pinned by `tests/test_cli.py::test_common_options_work_before_and_after_the_subcommand`.

### D13 — `--log-level` was rejected after the subcommand

`crashflow run --log-level ERROR` exited with `unrecognized arguments` while
`crashflow --log-level ERROR run` worked. This broke every scripted worker
launch, including all of `tests/test_crash_recovery.py`. `--log-level` moved
into `_add_common` with `argparse.SUPPRESS`, so it is accepted in either
position, consistently with `--db`.

Pinned by every test in `tests/test_crash_recovery.py`, which launches workers
with `--log-level ERROR` after the subcommand.

### D14 — Engine errors escaped the CLI as tracebacks

`crashflow cancel ghost` printed a Python traceback and exited 1, because
`main()` caught only `OSError`, `ValueError` and `RuntimeError` while
`CrashFlowError` derives directly from `Exception`. `main()` now reports
`CrashFlowError` and `sqlite3.Error` as a single `error: …` line with exit
code 2.

Pinned by `tests/test_cli.py::test_cancel_unknown_task_exits_non_zero` and
`::test_add_rejects_an_unknown_dependency`.

### D17 — The chaos CI job could not run pytest

The first CI run on the published repository failed: all six test-matrix jobs
passed, but the `load` job died with `No module named pytest`. Its install step
used `python -m pip install -e .`, which installs the engine and nothing else,
while only the `test` job installed the `dev` extra that provides pytest. The
upload step then failed too, because the report it looks for had never been
written.

Nothing in the test suite could see this: the workflow is not exercised by any
test, and the job had never run anywhere before it ran on GitHub. Fixed by
installing `.[dev]` in the `load` job, and pinned by
`tests/test_ci_config.py`, which reads the workflow and fails if any job that
invokes `pytest` does not install the dev extra — verified to fail against the
broken version of the file.

### D18 — The lock injector gave up instantly, so a fast machine could pass a chaos run that injected almost no locks

The first green CI run of the published repository reported `ok: true` for the
full 10 004-task chaos run — with `db_locks: 1`. `hold_lock()` opened its
connection with `timeout=0.0` and `PRAGMA busy_timeout = 0`, so whenever the 16
workers already held the write lock the injector raised `SQLITE_BUSY`, swallowed
it, and counted nothing. The faster the machine, the less chaos it delivered,
and nothing in the report said so. This is the same failure mode as D11: a
passing run that silently skipped the scenario it claims to cover.

`hold_lock()` now waits up to 250 ms for the lock, the report carries
`db_lock_attempts` next to `db_locks` (and `kill_attempts` next to `kills`),
and the audit fails with `lock_injection_happened` / `worker_kills_happened` if
chaos was requested but never delivered. The in-suite chaos test asserts
`db_locks >= 1` as well.

Pinned by `tests/test_load.py::test_the_audit_fails_when_the_chaos_never_landed`
and `::test_chaos_run_keeps_every_invariant`.

---

## 3. Design decisions that prevent a class of defect

These were decided before the code was written, so nothing was ever broken by
them. They are listed separately to keep section 1 honest.

* **Two retry budgets.** `attempt`/`max_attempts` counts handler failures;
  `reclaims`/`max_reclaims` counts lease expiries. A worker killed mid-task must
  not burn the task's own retry budget, or a chaos run fails healthy tasks — but
  an unbounded reclaim loop is worse, hence the second budget.
* **`executescript` is never used.** It implicitly commits any open transaction,
  which would silently break the `BEGIN IMMEDIATE` that `initialize()` holds.
  The schema is split on `;` and executed statement by statement inside that
  transaction.
* **`fail()` before `mark_lost()` on timeout.** The heartbeat thread fails the
  task first, which clears the fencing token; the handler's late
  `store.complete()` then matches zero rows and cannot overwrite the failure.
* **The reaper reads before it writes.** `reclaim_expired()` first checks
  whether anything has expired and returns without taking the write lock if not,
  so 16 idle reapers do not contend with the claimers.
* **Every worker reaps.** Recovery never depends on a privileged process: if all
  workers die, the first one back reclaims the orphaned leases.

---

## 4. Test-side corrections

These were mistakes in the tests, not in the engine. They are recorded because
a wrong test is as dangerous as a wrong implementation.

* A starvation test asserted a bound its parameters could not reach: a priority
  gap of 100 with `aging_ms=100` needs 101 rounds, not 40. Corrected to
  `gap=10`, and the assertion now also proves conservation of the whole task
  set. The ordering logic was never wrong.
* A random-DAG cycle test appended an edge that did not necessarily close a
  cycle. Corrected to reverse an existing edge.
* A fencing test expected `lease_lost == 1` but observed `fenced_out == 1`. That
  was the *correct* behaviour — the worker in that test never heartbeats, so the
  database fence is the only guard. Split into two tests: one asserting the
  silent-expiry write is fenced, one with `heartbeat_ms > lease_ms` to exercise
  the heartbeat-observed `LeaseLost` path.
* Two tests referenced a dependency that had not been submitted, and one forced
  a `ran_with_unmet_dependency` violation that the engine correctly prevented;
  both now set up the violation explicitly.
* `test_worker_aborts_a_handler_when_the_heartbeat_reports_lease_loss` flaked
  once on the macOS CI runner: with `heartbeat_ms=400` and a 350 ms sleep, a
  slow claim pushed the first heartbeat into the sleep window and renewed the
  lease before the test tried to reclaim it. The heartbeat now waits 2 s, so the
  150 ms lease lapses with a wide margin.

---

## 5. `0.2.0-alpha` release audit — findings fixed in `0.2.0-alpha.1`

Findings A1–A8 were reproduced against the published `0.2.0-alpha` code and
fixed for `0.2.0-alpha.1` (`0.2.0a1` on PyPI). The `0.2.0a0` artifact still
contains them.

Independent post-release audit of tag `v0.2.0-alpha` (`08bc870`; `main` at
audit time adds only the docs commit `cd5f2ea`). Every finding below was
reproduced against the release code using temporary databases. None was fixed
in the published `0.2.0-alpha`; all were fixed on `main` and released in
`0.2.0-alpha.1`, pinned by regression tests. Each entry keeps the observed
behaviour, impact and fix direction, followed by what changed.

### A1 — Approval content binding is bypassed when `details` is omitted in-process *(High, fixed in 0.2.0-alpha.1)*

`docs/INTEGRATION.md` §8 promises that an approval is bound to the canonical
JSON of the `details` passed to `require_approval`, so content A never
authorises content B under the same action name. However,
`ExecutionContext.require_approval()` passes `details=None` to
`TaskStore.approval_decision()` (and then `request_approval()`), and
`approval_decision()` skips the content comparison whenever `details is None`.
An approval granted for `details={"text": "A"}` therefore authorises a later
in-process call to `ctx.require_approval("publish")` with no details at all.

Reproduced: claim a task, call `ctx.require_approval("publish", {"text": "A"})`,
`store.approve(...)`, claim again, then call `ctx.require_approval("publish")`
with no `details` — it returns immediately instead of re-parking for review.
The isolated proxy has the opposite behaviour: it forwards omitted details as
`{}`, which mismatches the stored `{"text": "A"}` and re-parks, so the same
handler behaves differently in-process and isolated.

Fix direction: make omitted `details` canonicalise to `{}` everywhere (or
require `details` explicitly), so `approval_decision` always compares content;
add regression tests covering omitted details in both runtimes.

Fixed on `main`: omitted `details` canonicalise to `{}` in `ExecutionContext.require_approval`, the isolated proxy and `TaskStore.approval_decision`, which now always compares canonical content. Pinned by `tests/test_checkpoints_approvals.py::test_approval_is_bound_to_action_and_exact_content`, `::test_approval_bound_to_action_and_exact_content_with_empty_details` and `::test_changed_content_requires_fresh_approval_in_worker`.

### A2 — Cancellation racing approval/unknown transitions can wedge a task in `pending` with `cancel_requested=1` *(High, fixed in 0.2.0-alpha.1)*

`cancel()` on a running task only sets `cancel_requested = 1`; the handler
observes it on a later heartbeat/check. In that window:

* `request_approval()` checks `state='running'` and the fencing token but not
  `cancel_requested`, so it moves the task to `awaiting_approval` with the flag
  still set. `approve()` then moves `awaiting_approval → pending` without
  clearing the flag.
* `mark_unknown()` likewise ignores `cancel_requested`, so a handler raising
  `UncertainOutcome` after a cancel request parks the task `unknown` with the
  flag still set. `resolve_unknown(..., outcome="retry")` moves it to `pending`
  without clearing the flag (and also leaves the previous `error` text on the
  row).

Reproduced: with a claimed task whose token is still valid, call
`store.cancel("a")`, then `store.request_approval("a", token, "publish", ...)`
successfully, then `store.approve("a", "publish")`. The row is `pending`,
`cancel_requested=1`; `claim()` skips it forever, `is_idle()` returns `True`,
and `verify()` reports `pending_with_cancel_flag`. The same wedge occurs via
`mark_unknown()` + `resolve_unknown(..., "retry")`.

Related state-machine defect in `approve()`/`deny()`: the approval row is
updated first, then the task update uses `WHERE state='awaiting_approval'`.
If that task update matches zero rows, the body returns `False` (so
`Database.write()` commits instead of rolling back) and the approval decision
is changed anyway. Reproduced by moving the task out of `awaiting_approval`
and calling `approve()`: it returns `False`, yet the approval row becomes
`approved` while the task stays in its other state.

Fix direction: treat `cancel_requested` as fencing/cancellation in
`request_approval` and `mark_unknown` (or cancel the task there); clear
`cancel_requested` and `error` when returning to `pending`; validate the task
state before changing the approval row, or raise to roll back on mismatch;
extend `verify()` to detect cancel-flagged `awaiting_approval` as well.

Fixed on `main`: `request_approval` and `mark_unknown` let a pending cancel win by transitioning the running task to `cancelled` and blocking dependents; `approve`/`deny` validate task and approval states before either update and raise to roll back on mismatch; `approve` and all `resolve_unknown` outcomes clear `cancel_requested` (and stale `error` on retry); `verify()` reports `awaiting_approval_with_cancel_flag` and `unknown_with_cancel_flag`. Pinned by `tests/test_checkpoints_approvals.py::test_approval_request_after_cancel_wins_over_parking`, `::test_approve_and_deny_do_not_commit_when_task_left_awaiting`, `::test_verify_detects_cancel_flag_on_parked_states` and `tests/test_uncertain_effects.py::test_mark_unknown_after_cancel_transitions_to_cancelled`, `::test_resolve_unknown_retry_clears_cancel_flag_and_stale_error`.

### A3 — `requeue()` bypasses uncertain-effect reconciliation and can run concurrent/duplicate external actions *(High, fixed in 0.2.0-alpha.1)*

`requeue()` is documented in `docs/INTEGRATION.md` §6/`ARCHITECTURE.md` §10 as
clearing handler data, but it resets **any** task state to `pending` in one
shot and calls `_clear_task_data()`, which deletes `checkpoints`, `approvals`
and `uncertain_effects`, without stopping a running worker or consulting
whether a non-idempotent action is unresolved.

Reproduced on an `unknown` task with an open `publish` marker: `store.requeue`
returns `1`, the marker is gone, the task is `pending` and immediately
claimable. This directly contradicts the stated rule that an `unknown` task
has its markers stay in place and is never retried automatically, bypassing
`resolve_unknown(..., outcome="retry")` (whose whole purpose is an explicit
post-verification decision). Requeueing a `running` task has the same problem:
it clears owner/token immediately without flagging the old worker, so a new
attempt can be claimed and execute concurrently with the old handler whose
markers/checkpoint were just deleted. The `requeue()` docstring's claim that
"External effects are protected by the stable idempotency key" is only true
for receivers honouring R1–R5; ordinary non-idempotent sites have no such
protection.

Fix direction: refuse `requeue()` for `unknown` (and preferably `running`)
tasks, or require an explicit force/resolve path with documented warnings;
update the docstring and §6 wording so requeue is not presented as safe for
in-flight non-idempotent effects.

Fixed on `main`: `requeue()` refuses `unknown` tasks and any target with an open uncertain-effect marker, refuses `running` targets unless explicit `force=True` / CLI `--force` is passed (with docstring/docs warning that in-flight non-idempotent effects may still land), and its docstring no longer claims general idempotency-key protection. Internal requeue-while-running tests pass `force=True`. Pinned by `tests/test_checkpoints_approvals.py::test_requeue_refuses_an_open_effect_and_keeps_state`, `tests/test_uncertain_effects.py::test_requeue_refuses_unknown_and_running_without_force` and `tests/test_cli.py::test_requeue_running_requires_force`.

### A4 — Fenced isolated-handler RPC does not mark the local lease lost, so the child can continue after fencing *(Medium, fixed in 0.2.0-alpha.1)*

In-process `ExecutionContext` methods call `self.lease.mark_lost()` when a
fenced store write returns `False`. The isolated parent path in
`Worker._isolated_request()` (`save_state`, `begin_effect`, `end_effect`,
`require_approval`) raises `LeaseLost` to the child but does **not** call
`inflight.lease.mark_lost()`. `_run_isolated()` catches the exception, sends
the error frame to the child, and continues its poll loop; the local lease
mirror only becomes lost when a later heartbeat observes it (up to
`heartbeat_ms` later). A handler that catches `LeaseLost` can keep executing
side effects in that window instead of being force-killed.

Reproduced with a real child handler: while it waited on a signal, the task
row was fenced to another owner/token. `ctx.save_state()` raised `LeaseLost`
inside the child; the child caught it, wrote a marker file, and returned a
result. The parent accepted the result path and `inflight.lease.lost` was
still `False` (the subsequent store write would fence out, but stopping was
delayed and the child's local side effect already ran).

Fix direction: call `inflight.lease.mark_lost()` whenever a proxied store call
is fenced out (and let the outer loop raise/kill before returning to the child
where possible); add a real-child regression test for a caught `LeaseLost`.

Fixed on `main`: `_isolated_request` marks the local lease lost on every fenced store call and `_run_isolated` re-raises `LeaseLost` so the `finally` block kills the child instead of sending the error back. Pinned by `tests/test_isolated_handlers.py::test_fenced_child_write_kills_child_instead_of_letting_it_continue` with a real child handler that catches `LeaseLost`.

### A5 — A transient `store.fail()` error permanently loses the handler timeout *(Medium, pre-existing, fixed in 0.2.0-alpha.1)*

`Worker._heartbeat_once()` sets `item.timed_out = True` before calling
`self.store.fail(...)`. The exception handler in `_heartbeat_loop()` logs and
swallows a failure (for example, DB pressure exhausting retries). On the next
heartbeat, the already-`timed_out` item is skipped, `mark_lost()` was never
called, and the lease keeps being renewed — so the timed-out handler can run
indefinitely and its timeout is never enforced.

Reproduced with a stub store whose first `fail()` raises `RuntimeError` and
whose later calls succeed: after two `_heartbeat_once()` calls,
`fail_calls == 1`, `item.timed_out == True`, `lease_lost == False`, and
`stats.timeouts == 0`.

Fix direction: set `timed_out` only after `store.fail()` succeeds (or clear it
on failure and retry next tick), and mark the lease lost in a `finally` path.

Fixed on `main`: `_heartbeat_once()` sets `timed_out`, marks the lease lost and increments `timeouts` only after `store.fail()` succeeds, so a transient error is retried on the next heartbeat. Pinned by `tests/test_worker.py::test_timeout_is_retried_after_a_transient_store_error`.

### A6 — `outcome_unknown` event reports a reclaim count that is never persisted *(Low, fixed in 0.2.0-alpha.1)*

`reclaim_expired()` passes `reclaims=row["reclaims"] + 1` to `_park_unknown()`
when an expired task with an open marker is parked `unknown`. The event detail
records that incremented number, but `_park_unknown()`'s `UPDATE tasks` does
not write `reclaims` back to the row, so the task row still shows the old
value. Reproduced: first reclaim with `publish` open emits
`{"effects": ["publish"], "reason": "lease_expired", "reclaims": 1}` while
`get_task(...).reclaims == 0`.

Fix direction: increment `reclaims` in the same `UPDATE` that parks the task,
or emit the persisted counter value (and decide whether reclaim budget should
count unknown-parking reclaims).

Fixed on `main`: `_park_unknown()` writes `reclaims = COALESCE(?, reclaims)` in the same update that emits the event detail. Pinned by the extended `tests/test_uncertain_effects.py::test_reclaim_expired_with_unresolved_effect_parks_unknown`.

### A7 — `status --task` reports `has_checkpoint: false` for a valid empty checkpoint *(Low, fixed in 0.2.0-alpha.1)*

`cmd_status()` computes `detail["has_checkpoint"] = bool(store.load_checkpoint(...))`.
A checkpoint row containing `{}` (a normal fresh handler state saved via
`ctx.save_state()`) — or `[]`, `0`, `false`, `null` — is truthy-falsey and
reported as absent even though the row exists. Reproduced: `save_checkpoint`
with `{}` returns `True` and the row exists, while `bool(load_checkpoint())`
is `False`. Fix by checking row existence (`load_checkpoint` returning `None`
for absence) rather than truthiness.

Fixed on `main`: `TaskStore.has_checkpoint()` checks row existence and `cmd_status()` uses it. Pinned by `tests/test_cli.py::test_status_reports_an_empty_checkpoint_as_present`.

### A8 — Release documentation drift in the `0.2.0-alpha` tag *(Low, fixed in 0.2.0-alpha.1)*

* `README.md` at the tag and on `main` says "**350 tests**", while
  `python -m pytest --collect-only` collects **360** tests and `CHANGELOG.md`
  states 360 total.
* `crashflow/isolate.py`'s module docstring says handlers run as
  `python -m crashflow.isolate module:function`; `build_child_argv()` actually
  launches `python -c "from crashflow.isolate import main; ..."` and
  `docs/INTEGRATION.md` §9 correctly describes `python -c`.

These do not affect runtime behaviour but make the release artifact's
documentation inaccurate.

Fixed on `main` in documentation only: `isolate.py` describes the actual `python -c` launch, README reports the current collected test count (372 after the audit regression tests), and ARCHITECTURE/INTEGRATION/CHANGELOG reflect the fixes above. The published `0.2.0a0` artifact retains the old wording.

---

## 6. `0.2.0-alpha.1` audit findings (B1–B4)

Independent audit of the published `0.2.0-alpha.1` artifact with focus on
approval, `unknown` parking and isolated-handler killing. All four were
reproduced against that release and are fixed on `main` for
`0.2.0-alpha.2`; the published `0.2.0a1` artifact still contains them.

### B1 — Stale worker can consume an old approval and keep doing side effects *(Medium, fixed in 0.2.0-alpha.2)*

`TaskStore.approval_decision(task_id, action, details=...)` read the
`approvals` row without checking whether the caller still owned the task.
`ExecutionContext.require_approval()` and the isolated proxy called it that way,
so a worker acting under an expired/reclaimed lease could see `"approved"` and
continue. Scenario: worker W1 claims the task after approval, blocks before
`require_approval`, and its lease expires; the reaper returns the task to
`pending`, W2 claims it and completes the approved action, then W1 reaches
`require_approval`, reads the same approval row and proceeds to its own side
effects. Fencing eventually rejects W1's task-state writes, but the local
action has already happened.

Fix: `approval_decision()` accepts a keyword-only `fencing_token`. When
supplied, the query joins `tasks` and returns a decision only while
`t.state='running' AND t.fencing_token=?`; otherwise it returns `None`.
`ExecutionContext.require_approval()` and the isolated
`_isolated_request` pass their current token, so a stale caller sees no
decision and falls through to the fenced `request_approval()` path, which
returns `False` and raises `LeaseLost`. On the isolated path the parent marks
the lease lost and kills the child. The token-less form remains a read-only
inspection helper; workers never use it without a token.

Pinned by
`tests/test_checkpoints_approvals.py::test_approval_decision_is_fenced_when_token_is_supplied`,
`tests/test_checkpoints_approvals.py::test_stale_worker_cannot_resume_on_old_approval_in_process`
and
`tests/test_isolated_handlers.py::test_isolated_stale_worker_cannot_resume_on_old_approval`.

### B2 — Isolated child blocked in proxied `ctx.call_external()` could not be force-killed on timeout *(Medium, fixed in 0.2.0-alpha.2)*

When an isolated child requested `call_external`, the parent's
`_run_isolated()` handled `_isolated_request` synchronously and executed
`self.external.call(...)` inline in the executor thread. If that external call
blocked, timeout/cancellation/lease-loss could not be observed by the parent
poll loop, the child was not killed, the executor slot stayed occupied, and
`proc.kill()` was deferred until the external call returned (which could be
never). The heartbeat could mark the task failed/lease lost, but the worker
remained wedged.

Fix: `_wait_external_call()` runs the external call in a per-claim daemon
thread and puts its outcome on a small queue. The parent loop polls
`inflight.lease.check()` and child liveness every ~50 ms while waiting; if the
lease is lost, the child exits, or a timeout/cancel fires, it raises/returns,
the `finally` block kills the child and the executor slot is freed. A result
arriving after abandonment is discarded. The call still uses the same stable
idempotency key and fencing token, and the remote operation may still land:
the parent Python thread cannot be force-killed, so receiver guarantees and
uncertain-effect markers remain necessary for non-idempotent calls.

Pinned by
`tests/test_isolated_handlers.py::test_timeout_kills_child_blocked_in_proxied_external_call`.

### B3 — `end_uncertain_effect()` returned success and wrote a checkpoint without a matching open marker *(Low, fixed in 0.2.0-alpha.2)*

The old `TaskStore.end_uncertain_effect()` accepted an empty name, executed
`DELETE FROM uncertain_effects WHERE task_id=? AND effect=?`, ignored a zero
row count (the event was emitted only `if cur.rowcount`), then upserted the
checkpoint whenever one was passed and returned `True`. Calling
`ctx.end_uncertain_effect("pubish", {"publish_confirmed": True})` for an open
`"publish"` marker therefore returned success, left the real `"publish"` marker
open, and wrote a misleading confirmed checkpoint; `ExecutionContext` had also
already assigned `self.state = state` before the store call, and the isolated
proxy did the same before its RPC.

Fix: both `begin_uncertain_effect()` and `end_uncertain_effect()` require a
non-empty string effect name. `end_uncertain_effect()` checks the fence first,
deletes the exact marker, and raises `ValueError` inside the transaction when
`rowcount == 0`, before any checkpoint upsert/event; the transaction rolls
back, so the marker and previous checkpoint remain unchanged. `_json` runs
inside the same transaction for the same reason. In-process and isolated
contexts validate JSON before calling, assign `state` only after the store/RPC
succeeds, and translate store `TypeError`/`ValueError`/`RecursionError` into
`HandlerError` (preserving the missing-marker message across the process
boundary).

Pinned by
`tests/test_uncertain_effects.py::test_end_uncertain_effect_requires_matching_open_marker`,
`tests/test_uncertain_effects.py::test_context_end_uncertain_effect_wrong_name_cannot_write_checkpoint`
and
`tests/test_isolated_handlers.py::test_isolated_wrong_effect_end_parks_unknown_without_checkpoint`.

### B4 — `Worker.run_once()` ignored heartbeat, timeout, reclaim and isolated kills *(Low, fixed in 0.2.0-alpha.2)*

`Worker.run_once()` claimed and executed tasks inline with no heartbeat or
reaper support threads. A task timeout was never enforced, leases were not
renewed, cancellation/lease-loss was not polled during handler execution, the
reaper did not run, and an isolated child could not be force-killed for the
duration of the call — while the CLI's `run --once` went through threaded
`run()`, so the Python API and CLI behaved differently.

Fix: `run_once()` starts short-lived daemon heartbeat and reaper threads for
the claimed batch (with a local stop event instead of the shared run stop
event), executes the claims inline, and joins the support threads in a
`finally` block. The heartbeat loop enforces task timeout and lease loss,
the isolated loop observes timeout/lease loss and kills the child, and the
reaper runs as under `run()`. Behaviour now matches `run()` for a batch and
returns the number of tasks processed.

Pinned by
`tests/test_isolated_handlers.py::test_isolated_run_once_enforces_timeout_and_kills_child`,
where a child sleeping for 2 s with a 200 ms task timeout is killed promptly
and `run_once()` returns well before the handler would finish.

---

## 7. PR #5 self-audit findings (C1–C4)

Self-audit of the `0.2.0-alpha.2` changes on PR #5 (B1–B4 fixes above) found
three remaining gaps in the new `run_once()` parity and effect-name validation.
All are fixed in `0.2.0-alpha.2` before publication.

### C1 — `run_once()` tracked batch claims only when each task started *(Medium, fixed in 0.2.0-alpha.2)*

The new `run_once()` support threads were started after `store.claim()`
returned a whole batch, but each claim was added to `_state.inflight` only
inside the execution loop, immediately before its handler ran. With
`threads > 1` and `batch > 1`, claims still queued behind the first inline
handler were therefore invisible to the heartbeat and timeout logic while the
reaper could see their leases. A task claimed at the start of a batch longer
than its lease could be reclaimed while waiting, then executed with a stale
token and fenced out (consuming a reclaim and leaving the task pending).
Reproduced with two claimed tasks, a 250 ms lease and an 800 ms first handler:
the second task was reclaimed (`fenced_out=1`, `reclaims=1`) before execution.

Fix: track every claimed task before starting the heartbeat/reaper support
threads, execute the already-tracked items inline, and untrack leftovers in
`finally`. The heartbeat now renews every lease in the batch and task timeouts
apply to queued claims consistently.

Pinned by
`tests/test_worker.py::test_run_once_batch_keeps_later_claims_leased`.

### C2 — `run_once()` skipped reaping when the initial claim was empty *(Low, fixed in 0.2.0-alpha.2)*

`run_once()` returned early when `store.claim()` returned no claims, which is
exactly what happens when the only task is `running` under an expired lease
from a dead worker (`claim()` only selects `pending` rows). Because no support
reaper was started, repeated `run_once()` calls returned `0` forever and never
recovered the expired task, unlike `run()`. The test drain helper had hidden
this by calling `store.reclaim_expired()` itself.

Fix: `run_once()` runs one `reclaim_expired()` pass before claiming (and
counts the result in `stats.reclaims`), then claims and executes as before.
A reclaimed expired task becomes claimable and is processed in the same call.

Pinned by
`tests/test_worker.py::test_run_once_reclaims_expired_leases_before_claiming`.

### C3 — `begin_uncertain_effect()` name-validation and error parity *(Low, fixed in 0.2.0-alpha.2)*

The store rejected empty, whitespace and non-string effect names for both
`begin_uncertain_effect()` and `end_uncertain_effect()`, but the begin path was
less strict around the boundary: `ExecutionContext.begin_uncertain_effect()`
let the store's `ValueError` escape unwrapped (while `end_uncertain_effect()`
and the docs describe `HandlerError` in context), and the isolated parent
coerced the frame's effect name with `str(msg.get("effect", ""))`, so a child
passing `123` or `None` produced a valid marker named `"123"`/`"None"` while
the in-process context rejected it. The isolated child now validates the name
locally, the parent validates the raw value and wraps errors as `HandlerError`,
and `ExecutionContext` wraps `TypeError`/`ValueError`/`RecursionError` from
`begin_uncertain_effect()` as `HandlerError`.

Pinned by
`tests/test_uncertain_effects.py::test_context_begin_uncertain_effect_invalid_name_raises_handler_error`
and
`tests/test_isolated_handlers.py::test_isolated_begin_invalid_effect_name_is_rejected`.

### C4 — Cancellation was forwarded to an isolated child instead of killing it *(Medium, fixed in 0.2.0-alpha.2)*

When the parent loop of an isolated handler observed cancellation while proxying
`call_external()` (or another request), the `except TaskCancelled` path treated
it like an ordinary handler exception and sent an error frame back to the child.
A child blocked in a proxied external call was not terminated by the parent's
`finally: proc.kill()` while it could catch the `TaskCancelled` error and keep
running side effects, unlike lease loss which was already re-raised. The parent
now re-raises any `TaskCancelled` that is not an `ApprovalDenied` decision, so
the loop exits and the child is force-killed immediately; `ApprovalDenied` is
still forwarded as a handler-visible error from `require_approval()`.

Pinned by
`tests/test_isolated_handlers.py::test_cancel_kills_child_blocked_in_proxied_external_call`.
