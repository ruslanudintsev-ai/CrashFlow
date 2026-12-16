# CrashFlow architecture

CrashFlow executes a DAG of dependent tasks on a pool of independent worker
processes, and recovers automatically when any of those processes dies.

The whole design follows from one decision: **all coordination lives in a single
SQLite database in WAL mode, and every state transition is a single conditional
`UPDATE` inside a `BEGIN IMMEDIATE` transaction.** There is no coordinator
process, no message broker, no leader election. A worker that crashes takes
nothing with it except the leases it held, and those expire on their own.

---

## 1. Components

| Module | Responsibility |
| --- | --- |
| `crashflow/db.py` | SQLite handle: thread-local connections, `BEGIN IMMEDIATE` transactions, busy-retry, schema |
| `crashflow/graph.py` | Pure graph algorithms: cycle detection, topological order, transitive dependents |
| `crashflow/models.py` | `TaskSpec`, `ClaimedTask`, `TaskRow`, `TaskState` |
| `crashflow/store.py` | **The only module that mutates task state.** Claim, heartbeat, complete, fail, cancel, requeue, reclaim, verify |
| `crashflow/retry.py` | Exponential backoff with jitter |
| `crashflow/context.py` | What a handler sees: lease checks, cancellation-aware sleep, external calls |
| `crashflow/handlers.py` | Built-in handlers and the registry |
| `crashflow/worker.py` | Claim loop, executor threads, heartbeat thread, reaper thread, graceful shutdown |
| `crashflow/external.py` | External-service simulator with its own durable storage and fault injection |
| `crashflow/extserver.py` | Optional HTTP front end for the simulator |
| `crashflow/cli.py` | Command line interface |

`store.py` is the heart; everything else is a client of it. No other module
writes to the `tasks` table, which is what makes the invariants in §6 checkable
in one place.

---

## 2. Data model

```
tasks(
  id, type, payload, state, priority, pending_deps,
  attempt, max_attempts,          -- handler failures
  reclaims, max_reclaims,          -- lease expiries (infrastructure crashes)
  runs, owner, fencing_token,
  lease_expires_at, lease_ms, granted_lease_ms, timeout_ms,
  next_run_at, idempotency_key, cancel_requested,
  created_at, updated_at, started_at, finished_at, result, error)

task_deps(task_id, depends_on_id)     -- PK on both columns
events(seq AUTOINCREMENT, ts, task_id, worker_id, event, fencing_token, attempt, detail)
counters(name, value)                 -- 'fencing': globally monotonic token source
control(key, value)                   -- shutdown requests
stop_requests(worker_id, ts)
meta(key, value)                      -- schema_version
```

Schema v2 adds the additive agent-integration tables `checkpoints`, `approvals`
and `uncertain_effects` described in §10.

States: `pending → running → succeeded | failed | cancelled`, plus `blocked`
for tasks whose upstream failed terminally. `pending` covers both "waiting for
dependencies" and "waiting for a retry backoff"; the distinction is
`pending_deps > 0` versus `next_run_at > now`.

The invariant tying `pending` and `blocked` together: a task is `pending` only if
every dependency of it can still succeed (is pending, running or succeeded). If
a dependency is already dead (`failed`, `cancelled` or `blocked`) — whether at
submission, after `add_dependency`, or after `requeue` — the task is `blocked`
with an explanatory `error` and never enters the queue as an unclaimable
`pending` row.

Two details worth calling out:

* **`pending_deps` is denormalised.** It is decremented in the same transaction
  that completes a dependency, so "is this task claimable" is a single indexed
  predicate instead of a join over the whole graph. `verify()` can recompute it
  and report drift; `requeue()` rebuilds it from scratch.
* **Two separate budgets.** `attempt`/`max_attempts` counts *handler* failures.
  `reclaims`/`max_reclaims` counts *lease expiries*. A worker that is killed
  mid-task must not burn the task's own retry budget — otherwise a chaos run
  fails healthy tasks — but an unbounded number of reclaims would allow an
  infinite crash loop, so that budget exists too.

---

## 3. Claiming a task (atomic assignment)

`TaskStore.claim()` runs one `BEGIN IMMEDIATE` transaction:

1. `SELECT` up to `limit` claimable tasks, ordered by effective priority (§5).
2. `UPDATE counters SET value = value + n WHERE name = 'fencing'` and read the
   new high-water mark; the batch receives consecutive tokens
   `highest - n + 1 … highest`.
3. For each row:

   ```sql
   UPDATE tasks
      SET state='running', owner=?, fencing_token=?, lease_expires_at=?,
          granted_lease_ms=?, runs=runs+1, started_at=?, updated_at=?, next_run_at=0
    WHERE id=? AND state='pending' AND pending_deps=0 AND cancel_requested=0
   ```

   A row count of 0 means another process won the race; the row is simply not
   claimed.

`BEGIN IMMEDIATE` takes the write lock *before* reading, so two claimers can
never both read the same `pending` row and then both try to upgrade — the
classic reader→writer deadlock is impossible by construction. The correctness
claim is tested directly: 20 threads racing over the same tasks produce exactly
one winner per task (`tests/test_store.py`).

Because the token comes from a single global counter, **tokens are unique across
the whole system and strictly increasing over time**, including across process
restarts.

---

## 4. Leases, heartbeats and fencing

A claim grants a lease that expires at `lease_expires_at`. The worker's
heartbeat thread renews it every `heartbeat_ms` (default `lease_ms / 3`).

**Fencing** is what makes a stale worker harmless. Every worker-originated write
carries its token:

```sql
UPDATE tasks SET state='succeeded', …, fencing_token=NULL
 WHERE id=? AND state='running' AND fencing_token=?
```

If the lease expired and another worker reclaimed the task, the reclaim issued
a *higher* token, so the stale worker's `UPDATE` matches zero rows. It gets
`False` back, logs `completion_fenced_out`, and discards its result. A stale
worker cannot corrupt state even if it is alive, healthy and completely unaware
that it lost the lease — for example after a long stop-the-world pause.

The invariant "a fencing token exists only while a lease exists" is enforced by
clearing `fencing_token` on completion and on every terminal transition, and is
checked by `verify()`.

Cancellation is observed through the same channel: the heartbeat query adds
`AND cancel_requested = 0`, so a cancelled task's lease is deliberately **not**
extended, and the worker classifies the miss as `cancelled` rather than `lost`.

Once a task carries `cancel_requested = 1` it must never re-enter the queue —
`claim()` skips flagged rows, so a flagged `pending` task would be unclaimable
forever. Every path that could return a running task to `pending` (`fail()`,
`release()`) therefore transitions it to `cancelled` instead, and `complete()`
refuses a flagged task so a late handler result cannot resurrect it as
`succeeded`. `verify()` reports any `pending` row that still carries the flag.

### Bounding hung tasks

A handler that never returns must not wedge a worker forever. The heartbeat
thread enforces a per-task (or worker-wide) `timeout_ms`: it calls
`store.fail(...)` **first** and only then `lease.mark_lost()`. That order
matters — failing first clears the token, so the handler's later
`store.complete()` is fenced even if it ignores the signal and returns a
result. Handlers cooperate by calling `ctx.check()`, which raises `LeaseLost`
before `TaskCancelled`.

### Recovery

Every worker runs a reaper thread, so recovery never depends on a privileged
process: if all 16 workers are killed, the first one to come back reclaims the
orphaned leases. `reclaim_expired()` first does a cheap read
(`SELECT 1 FROM tasks WHERE state='running' AND lease_expires_at < ? LIMIT 1`)
and returns without taking the write lock when nothing has expired — a reaper
that finds nothing must not contend with the claimers.

Reclaiming branches on why the task was running: `cancel_requested` →
`cancelled`; `reclaims + 1 > max_reclaims` → `failed` (and dependents blocked);
otherwise → `pending` with `reclaims + 1`.

---

## 5. Priorities without starvation

```sql
ORDER BY (priority + CAST((:now - created_at) / :aging AS INTEGER)) DESC,
         created_at ASC, id ASC
```

Effective priority is the declared priority plus one point per `aging_ms` of
age. A low-priority task therefore gains one point per interval and eventually
outranks freshly submitted high-priority work. The task set that can outrank a
given task is finite — anything submitted after it has had less time to age —
so starvation is impossible while the ordering stays deterministic
(`created_at`, then `id`, as tie-breakers).

Dependencies still dominate: priority only orders *claimable* tasks, and a task
is claimable only when `pending_deps = 0`.

---

## 6. Invariants and `verify()`

`crashflow verify` (and `TaskStore.verify()`) reports violations of:

* `dangling_dependency` — an edge pointing at a task that does not exist;
* `pending_deps_drift` — the denormalised counter disagrees with the graph;
* `ran_with_unmet_dependency` — a task ran while a dependency was not `succeeded`;
* `running_without_lease` — a `running` task with no owner or no lease;
* `stale_fencing_token` — a token that is not the highest issued;
* `pending_with_cancel_flag` — a `pending` task that `claim()` would refuse;
* `pending_with_dead_dependency` — a `pending` task whose dependency is `failed`, `cancelled` or `blocked`, i.e. one that can never become runnable;
* `awaiting_approval_without_request` — an `awaiting_approval` task with no pending approval row;
* `stale_lease` — a non-running task that still has an owner or `lease_expires_at`, or a running task without them;
* `cycle` — the stored graph is not acyclic.

The load harness treats a non-empty `verify()` as a failure, which is what makes
"no data corruption" a checked claim rather than an assertion.

---

## 7. External operations and idempotency

The idempotency key is derived from the **task id** (`task:{id}`), never from
the attempt number. That single choice is what protects external effects across
crashes and retries: whichever worker eventually executes the task — attempt 1,
attempt 7, or a reclaim after three process kills — it presents exactly the same
key, so the receiver recognises the operation it already committed.

`ExecutionContext.call_external()` passes the current fencing token with every
call. The simulator rejects a token lower than the highest it has already seen
for that key (`StaleFencingToken`), which closes the window where a stale worker
could re-issue an operation after a newer worker already did.

**CrashFlow does not provide exactly-once against arbitrary external services.**
What it provides is at-least-once delivery with a stable key plus fencing, which
becomes effectively-once *if and only if* the receiver honours the contract in
`docs/LIMITATIONS.md`. The simulator implements that contract, and can inject a
failure in the exact window between "effect committed" and "result stored" —
including killing the calling process there.

---

## 8. Failure handling summary

| Failure | Detected by | Response |
| --- | --- | --- |
| Worker killed mid-task | lease expiry + reaper | task returns to `pending`, `reclaims += 1`, re-executed with the same idempotency key |
| Worker paused past its lease | fencing token on every write | stale writes match 0 rows and are discarded |
| Handler raises | executor thread | `fail()`: retry with exponential backoff, or terminal failure + block dependents |
| Handler never returns | heartbeat timeout | `fail()` then `mark_lost()`; the late result is fenced |
| Dependency failed terminally | recursive CTE | whole downstream cone → `blocked` |
| Failure while an uncertain-effect marker is open | open `uncertain_effects` row | task parked `unknown`, no retry unless an operator resolves it |
| Handler pauses for approval | `require_approval` | task → `awaiting_approval`, lease released, no worker slot held |
| New task, `add_dependency` or `requeue` meets a dead dependency | state check in the same transaction | task and its cone → `blocked`; never a pending wedge |
| Cancellation | `cancel_requested` + heartbeat | pending tasks transition immediately; running tasks stop at the next `ctx.check()` |
| Database locked | `SQLITE_BUSY` | busy timeout, then the **whole transaction body** is retried with jittered backoff |
| Duplicate submission | `idempotency_key` / spec comparison | identical spec is a no-op; a conflicting spec raises `DuplicateTask` |
| Cycle in dependencies | Kahn's algorithm | rejected before anything is written |

---

## 9. Concurrency model inside one worker

```
main thread      claim loop  → store.claim() → queue
N executor threads            → handler → store.complete()/fail()
heartbeat thread              → store.heartbeat() + timeout enforcement
reaper thread                 → store.reclaim_expired()
```

`run()` and `run_once()` share the same execution machinery. `run_once()`
first runs one reclaim pass (so expired leases from dead workers are recovered
even when nothing would be claimable yet), tracks every task in its claimed
batch before execution, starts short-lived heartbeat and reaper threads, and
executes the claimed tasks inline. Heartbeat renewal, task timeouts,
cancellation/lease-loss polling, reaping and isolated-child force-kill
therefore behave identically in both modes.

In-flight leases are tracked in a small guarded dict. On shutdown the worker
stops claiming, waits up to `shutdown_grace_ms` for in-flight work, then calls
`store.release()` for whatever is left — a graceful release does **not** consume
an attempt and makes the task immediately claimable again.

---

## 10. Agent integration primitives (schema v2)

Three additive tables support non-idempotent external agents; every write is
fenced like all other worker writes, and none of their contents are copied into
the event log.

* **`checkpoints`** — one opaque JSON document per task. `ctx.save_state()`
  upserts it under the current token and raises `LeaseLost` if fenced out.
  `claim()` LEFT JOINs it so the next attempt (retry, crash reclaim, approval
  resume, unknown-resolution retry) restores `ctx.state`. Terminal
  transitions, denial, cancel and an allowed `requeue()` clear it. Presence is
  checked by row existence (`has_checkpoint`), so a stored `{}` still counts.
* **`uncertain_effects`** — one marker per `(task_id, effect)` opened by
  `ctx.begin_uncertain_effect` and deleted by `ctx.end_uncertain_effect`.
  While a marker remains open, a retryable `fail()`, a lease-expiry reclaim, a
  shutdown release or `UncertainOutcome` moves the task to `unknown`
  (owner/lease/fencing cleared, no attempt consumed, `outcome_unknown` event)
  instead of returning it to `pending`. `pending_deps` of dependents is not
  released, so dependents wait. An `unknown` task can only be resolved
  explicitly: `resolve_unknown()` transitions to `succeeded` (unblock
  dependents), `failed` (block) or `pending` (delete markers, clear
  `cancel_requested`/`error`, keep checkpoint), or `cancel()` abandons it.
  `requeue()` refuses `unknown` tasks and any target with an open marker.
  Reclaim parking persists the incremented `reclaims` counter in the same
  update. Both `begin_uncertain_effect()` and `end_uncertain_effect()` require
  a non-empty string effect name (`HandlerError` in-process/isolated, store
  `ValueError`). `end_uncertain_effect(effect, checkpoint=...)` validates the
  effect name, requires a matching open marker, deletes it and upserts the
  confirmed checkpoint in the **same** fenced transaction (and emits one
  `uncertain_effect_end` event). If no matching marker is open the call raises
  inside the transaction (rolling back without touching the checkpoint or
  emitting an event) instead of reporting success. A crash therefore either
  leaves the marker open (parked `unknown`) or leaves the confirmed checkpoint
  durable; there is no window where the marker is closed but the confirmation
  is not recorded. Calling `end_uncertain_effect` without a checkpoint still
  has that window and is only appropriate when the action was definitively
  rejected. In-process and isolated contexts update `ctx.state` only after the
  fenced write succeeds.
* **`approvals`** — one row per `(task_id, action)` with canonical JSON
  `details`, `decision`, `reason`. `request_approval` moves the task to
  `awaiting_approval`, clears owner/lease/fencing so the worker slot is freed,
  and records `approval_requested`; if the running task has `cancel_requested`
  set, the cancellation wins and the task becomes `cancelled` instead.
  `approve()` validates task and approval states before changing either,
  returns it to `pending` clearing `cancel_requested`/`error` while keeping the
  checkpoint; `deny()` cancels it, clears task data and blocks dependents;
  neither commits a partial decision on a state mismatch. `verify()` reports
  an awaiting task with no pending approval row and cancel-flagged parked
  states. Decisions are bound to the action **and** the canonical JSON of
  `details`; omitted `details` canonicalise to `{}` everywhere (in-process and
  isolated), `approval_decision(task_id, action, details=..., fencing_token=...)`
  always compares content and returns no decision on a mismatch, and
  `request_approval` resets any previous non-pending decision to `pending` so
  changed content always needs fresh human review. When a `fencing_token` is
  supplied, the decision query joins `tasks` and returns a decision only while
  the task is `running` under that exact token; `require_approval()` and the
  isolated proxy pass their current token, so a stale worker whose lease was
  reclaimed sees no decision and falls through to the fenced
  `request_approval()` path (`LeaseLost`). The token-less form is a read-only
  inspection helper.
* **Event log privacy.** Every event `detail` is structural metadata only:
  task/worker ids, action/effect names, fixed reason codes (`handler_failed`,
  `lease_expired`, `released`, `uncertain_outcome`, `max_reclaims`, …), counts
  and delays. Handler error strings, `UncertainOutcome.details`, checkpoint,
  approval and effect details, results and operator reasons stay on local rows
  (`tasks.error`, `approvals`, `uncertain_effects`, `checkpoints`) and are
  never copied into `events`. Canary tests pin this boundary.

`is_idle()` ignores `awaiting_approval` and `unknown` tasks (they are not
work any worker can claim), and `status` counts them separately.

---

## 11. Process-isolated handlers

`HandlerRegistry.register_isolated(name, "module:function")` (CLI:
`--isolated-handler TYPE=module:function`) runs the handler in a child process
started by `crashflow.isolate`. The parent and child speak line-delimited JSON
over stdin/stdout: the child sends `hello`, `check`, `save_state`,
`begin/end_effect`, `require_approval` and `call_external`; the parent replies
with a result or a transferable error. All database mutation stays in the
parent and reuses the same fenced store methods as in-process contexts. The
`end_effect` request carries the confirmed checkpoint so the marker is closed
atomically with the checkpoint, and `require_approval` forwards the exact
`details` JSON so approval content binding is enforced identically across the
process boundary. The child's real stdout is moved to stderr before handler
code runs, so prints cannot corrupt protocol frames.

The worker's executor loop polls the lease and a reader-thread queue every
~50 ms while waiting for the child. For a proxied `call_external`, the parent
runs the external client call in a daemon thread and queues its outcome, so
the executor loop keeps polling lease loss and child liveness while the call is
blocked. On timeout, cancellation, lease loss, child exit or an error frame it
returns or raises, and the `finally` block calls `proc.kill()` on the child —
the only mechanism that stops a handler blocked inside a browser or network
call — while freeing the executor slot; late results from an abandoned
external call are discarded. Cancellation and lease loss observed in the
parent are re-raised rather than sent to the child, so the child is killed
immediately; `ApprovalDenied` from `require_approval` is still forwarded as a
handler-visible error. Fencing only removes the worker's right to write
task state; it does not undo or stop an external action already in flight
(including an abandoned parent-side call thread or a remote request that has
already been sent), which is why non-idempotent actions still need an
uncertain-effect marker (§10) and receiver guarantees. `require_approval`
requests forward the current fencing token for the fenced approval-decision
check described above.
