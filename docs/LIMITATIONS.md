# Limitations and required guarantees

This document is deliberately blunt. CrashFlow is a small, single-host,
SQLite-backed engine; the guarantees below are the ones that actually hold, and
the rest of this file is what does *not* hold.

---

## 1. CrashFlow does **not** give exactly-once for arbitrary external services

This is the most important limitation, so it comes first.

CrashFlow provides **at-least-once delivery** of a task's external operation,
with two properties that make a duplicate delivery harmless *when the receiver
cooperates*:

1. **A stable idempotency key.** The key is `task:{task_id}` (or an explicit
   key from the spec). It does not change between attempts, between retries,
   or between a first execution and a re-execution after a crash. Every worker
   that ever executes this task presents the same key.
2. **A fencing token.** Every call carries the caller's fencing token, which is
   globally unique and strictly increasing. A receiver that has already seen a
   higher token for a key can reject the older caller.

### What the receiver must guarantee

For "the effect happens once" to hold end to end, the receiving service must
provide all of the following:

| # | Requirement | Why it is needed |
| --- | --- | --- |
| R1 | **Idempotency by key.** Repeating a request with a key that was already processed returns the stored result and does **not** re-apply the effect. | CrashFlow will retry after a timeout, a crash, or a lost response, and cannot tell whether the first attempt landed. |
| R2 | **Atomicity of effect and key.** The effect and the record of the key are committed in one transaction (or the key is durably recorded *before* the effect). | If the effect can commit without the key being recorded, a retry re-applies it. |
| R3 | **Durability of the key.** The key survives a restart of the receiver. | Otherwise a retry after a receiver restart re-applies. |
| R4 | **Monotonic fencing.** The receiver rejects a request whose fencing token is lower than the highest it has already accepted for that key. | A stale worker that was paused past its lease must not be able to re-issue an operation a newer worker already performed. |
| R5 | **A response that is safe to lose.** The receiver must tolerate the caller disappearing at any point, including between committing and responding. | A retry may repeat the request after a lost response; the receiver must return the stored result without applying the effect again. |

If the receiver satisfies R1–R5, ordinary retry and lease-recovery paths can
repeat the request with the same key and achieve effectively-once effects in
practice. This is the cooperative-receiver path: a retry is safe because the
receiver deduplicates it. If the receiver does not satisfy these requirements
— for example a plain `POST /charge` with no idempotency support — a retry after
an ambiguous failure **can** produce a duplicate effect if the original request
already took effect. A crash by itself does not mean the effect was applied;
the risk is that CrashFlow cannot infer the remote outcome and an ordinary retry
may repeat a request that did take effect. This is a fundamental limit of
distributed systems, not a gap in this implementation.

This path is separate from the agent integration's **open uncertain-effect
marker**. When a handler brackets a non-idempotent action with a marker and
loses control before closing it, CrashFlow parks the task in `unknown` and does
not automatically retry it. An operator or application-specific reconciliation
code must inspect the external system and resolve the task. A `retry` resolution
is safe only after that verifier establishes that the effect did not happen (or
that repeating it is independently safe); if the effect did happen, resolve it
as `succeeded`. A marker is an explicit request for reconciliation, not an
idempotency mechanism.

The bundled simulator (`crashflow/external.py`) implements R1–R5 and can inject
a failure in exactly that window, including killing the calling process with
`os._exit(137)` after the effect has committed. The chaos load test relies on
this to check that no confirmed operation is applied twice.

### What CrashFlow guarantees on its own side

* A task is never silently dropped: it stays in the database. Interrupted work
  is made retryable when policy permits; an open uncertain-effect marker parks
  it in `unknown`, and an approval request parks it in `awaiting_approval`.
  These are nonterminal states and can wait indefinitely for operator or
  reconciliation action. Retry limits can also end in `failed`.
* A task never runs with an unmet dependency (checked by `verify()`).
* A stale worker can never write task state: every write is fenced by token.
* A hung handler cannot wedge a worker forever: the heartbeat thread enforces
  `timeout_ms`, fails the task, and fences the late result.

---

## 2. Platform and scale limits

* **Single host, single database file.** All coordination is one SQLite file.
  This is a deliberate simplification: it removes the need for consensus, but it
  means no network partition can occur — and also that the engine cannot span
  machines. Running workers on several hosts against one file on a network
  filesystem is **not** supported and is not safe.
* **One writer at a time.** SQLite serialises writes. `BEGIN IMMEDIATE` plus a
  busy timeout plus whole-transaction retry makes contention correct but not
  free: throughput is bounded by the single-writer lock. The published chaos run
  executed 10 004 tasks in 187.4 s — about 53 tasks/second — with 16 worker
  processes and 206 process kills; a workload with heavier handlers or larger
  payloads will be slower.
* **Clocks must agree.** Lease expiry, backoff and priority aging all use each
  process's own `time.time()`. On one host this is fine. Across hosts, clock
  skew can expire a lease early (harmless: the write is fenced and the task is
  retried) or late (a dead worker's task stays `running` longer). There is no
  monotonic-clock or lease-renewal protocol to hide this.
* **Recovery latency is bounded by the lease, not zero.** A killed worker's
  task is reclaimed after `lease_ms` plus up to one `reap_ms` interval. Shorter
  leases recover faster but risk spurious reclaims under load; `lease_ms / 3`
  for the heartbeat is the default balance.

---

## 3. Durability

* `durability="normal"` (the default for the task database) means **process**
  crashes are safe but an **OS** crash or power loss can lose the most recent
  committed transactions. Use `--durability full` for the task database if that
  matters; the simulator already defaults to `full`.
* A WAL file grows until a checkpoint runs. Workers checkpoint passively every
  `checkpoint_ms` (5 s by default); there is no aggressive truncation policy, so
  a very long run can accumulate a large `-wal` file.

---

## 4. Behavioural limits

* **Cancellation is cooperative.** A handler stops at its next `ctx.check()`.
  A handler that never checks keeps burning CPU until `timeout_ms` fires; its
  result is then fenced and discarded, so state stays correct, but the work is
  wasted.
* **`max_reclaims` bounds crash loops, not just failures.** A task whose
  handler reliably crashes the worker will eventually be failed by the reclaim
  budget. This is intentional — an unbounded reclaim loop is worse — but it
  means infrastructure instability can fail a healthy task.
* **Priority aging is coarse.** Ageing adds one priority point per whole
  `aging_ms` interval, so the ordering within an interval is by
  `created_at`, then `id`. It is starvation-free but not a fair-queueing
  scheduler.
* **No periodic or cron tasks.** CrashFlow schedules a DAG once. Re-running a
  graph means re-submitting it (identical re-submission is a no-op) or
  `requeue`-ing a task.
* **No task TTL, no deadlines across the whole graph.** Only per-task
  `timeout_ms` exists.
* **Results must be JSON-serialisable.** Handler return values are stored as
  JSON text; a non-serialisable result fails the task.
* **The event log grows without bound.** It is append-only and there is no
  retention or compaction. `crashflow events` pages through it by sequence
  number.
* **No authentication, no multi-tenancy, no per-queue rate limits.** The CLI
  assumes a trusted operator on the host.

---

## 5. AI-agent integration limits

These apply when CrashFlow drives an external agent such as a browser agent
(see [`INTEGRATION.md`](INTEGRATION.md)) that performs non-idempotent actions
on systems CrashFlow does not control.

* **`unknown` is parked, not solved.** When an external action was in flight
  with an open uncertain-effect marker and the worker died, timed out, released,
  or the handler raised, the task is moved to `unknown` and no worker claims it
  again. CrashFlow cannot determine whether the action happened; an operator or
  application-specific reconciliation code must inspect the external system
  and call `resolve_unknown` with `succeeded`, `failed` or `retry`. The verifier
  should resolve `succeeded` if the effect is present, and should choose `retry`
  only when absence (or independent repeat-safety) is established. Until then
  the task and its dependents wait. Tasks using a cooperative idempotent
  receiver instead follow normal retry/recovery: they can safely repeat the
  same keyed request without entering `unknown`. `requeue()` refuses `unknown`
  tasks and any target with an open marker; forcing a `requeue` of a `running`
  task fences the old worker only at its next heartbeat/write and is unsafe for
  in-flight non-idempotent effects.
* **Fencing is not stopping.** A fencing token prevents a stale worker from
  writing task state and from consuming an approval granted to another owner;
  it does not stop, recall or undo an external action that was already sent.
  Force-killing an isolated handler child stops the local process, not remote
  effects or grandchild processes the handler spawned.
* **In-process handlers can only be stopped cooperatively.** A thread blocked
  in a browser or network call ignores cancellation until it returns; its late
  result is fenced out, but the work is wasted. Use `register_isolated` /
  `--isolated-handler` when real process termination is required.
* **Force-stop limits.** `proc.kill()` targets the direct child process only
  (no job objects or process groups). If the worker itself is hard-killed, the
  isolated child is orphaned and exits at its next pipe write/`ctx.check()`, or
  lingers if it never checks and the OS does not clean it up. A proxied
  `ctx.call_external()` that is still blocked when the child is killed runs in
  a parent-side daemon thread; CrashFlow frees the executor slot and discards
  the late result, but cannot forcibly stop that Python thread or recall a
  request that already reached the remote service. Use receiver guarantees or
  an uncertain-effect marker for non-idempotent calls.
* **Isolated force-stop and task timeouts also apply to `run_once()`.** Both
  `run()` and `run_once()` track every claimed task, run reclaim passes,
  heartbeat/timeout enforcement, lease-loss/cancellation polling and
  child-kill support; `run_once()` starts short-lived support threads for its
  single batch and still returns only after its claimed tasks finish or time
  out.
* **Checkpoints are hints, not proof.** A checkpoint records what the handler
  saved; after a crash the handler must still verify external state before
  trusting it or repeating a non-idempotent action.
* **Atomic confirmation requires passing the state and a matching marker.**
  Calling `end_uncertain_effect(effect, confirmed_state)` validates the state,
  requires an open marker with that exact effect name, and closes the marker
  while saving the checkpoint in one transaction. A wrong or empty effect name,
  missing marker or stale lease raises (in-process/isolated `HandlerError`,
  store `ValueError`) without changing `ctx.state` or the stored checkpoint;
  an open marker left behind still parks the task `unknown`. `begin_uncertain_effect`
  applies the same non-empty string name rule and raises the same error types.
  Calling `end_uncertain_effect(effect)` without a state and then
  `save_state()` separately still has a crash window between the two writes;
  pass the confirmed state to `end_uncertain_effect`. A crash *during* the
  external action, before the marker is closed, always leaves the marker open
  and parks the task `unknown`.
* **`PermanentError` clears markers.** Raising it while an external action may
  still have happened discards the reconciliation marker and fails the task.
  Handlers must only raise it when the outcome is definitively known to be
  without uncertain side effects.
* **Approval binding is exact but local.** A decision applies only to the same
  `(task_id, action)` and the canonical JSON of `details`; changed details
  reset the request to `pending`. CrashFlow does not inspect the external
  service, so this binding is only as good as the handler supplying stable,
  complete details (exact operation, destination and content identifier or
  digest). An operator approving after a crash must still verify external state
  and review those details.
* **Approval decisions are only as good as the operator.** CrashFlow enforces
  that `awaiting_approval` tasks do not run until approved, that a decision for
  different content cannot authorise a request, that a decision is consumed
  only under the current `running` lease token (a stale worker that lost its
  lease cannot resume on an old approval and gets `LeaseLost`), and that
  denials cancel them, but it cannot verify that the approver checked the
  external state first.
* **No encryption at rest.** Payloads, checkpoints, approval details and
  uncertain-effect details are stored as plain JSON in the SQLite file and are
  visible via `status --task`. Do not store secrets or personal data in them.
  The event log is structural-only (no error text, details, results or operator
  reasons), but local `tasks.error`, `approvals.reason`, checkpoints and effect
  details remain plaintext local state.
* **Resolved `retry` keeps the checkpoint and approvals** and does not reset
  the attempt counter; it makes the task immediately claimable again. If the
  external state changed, the handler's own verification is the only guard
  against a duplicate.

---

## 6. What has *not* been tested

* Behaviour on a network filesystem, or with the database on a different host
  than the workers.
* Windows service / systemd integration; workers are plain processes.
* Very large single tasks (multi-megabyte payloads) — payloads are stored as
  JSON text in a row.
* SQLite versions other than the one bundled with Python 3.12 on the
  development machine.
* A real browser or LLM agent. The integration tests simulate a non-idempotent
  site with SQLite and cover crash, hang, approval and checkpoint scenarios;
  isolated-handler tests cover real child kills and orphan cleanup on Windows
  and POSIX, but not killing browser grandchildren.
* Cleaning an orphaned isolated child when the worker process itself is
  SIGKILLed and the child never calls the context again.
* Machine power loss or OS crash exactly at a transaction boundary; crash tests
  kill worker/handler processes with `os._exit` and `proc.kill()`, not the
  operating system (`durability="normal"` does not promise OS-crash durability).

---

## 7. Summary of the honest claim

> CrashFlow durably records task transitions, but task execution is retryable
> and may run more than once. `succeeded`, `failed`, `cancelled`, and `blocked`
> are terminal states; `unknown` and `awaiting_approval` are nonterminal and
> require reconciliation or an approval decision to proceed. With a cooperative
> idempotent receiver that honours R1–R5 above, retries can safely repeat the
> same keyed request. Without those receiver guarantees, an ambiguous outcome
> followed by a retry can duplicate an effect that already happened. For a
> non-idempotent action recorded by an open uncertain-effect marker, CrashFlow
> parks the task in `unknown` instead of retrying automatically. Closing a
> marker with `end_uncertain_effect(effect, confirmed_state)` requires a
> matching open marker, rejects invalid names without writing a checkpoint, and
> records the confirmation atomically with the close, and approval decisions
> bind to the exact action, canonical request details and the current running
> lease token.
