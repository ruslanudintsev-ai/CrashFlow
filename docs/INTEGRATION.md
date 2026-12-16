# Integrating an independent AI agent with CrashFlow

CrashFlow is the reliability layer; the agent is the execution layer. This
document is the stable contract between them. It is written so that a browser
agent such as [WebHands](https://github.com/ruslanudintsev-ai/WebHands) — or any
other agent that drives non-idempotent external actions — can use CrashFlow
without CrashFlow depending on it.

Nothing in `crashflow` imports WebHands, a browser, an LLM or any third-party
package. The examples below use fake data only.

---

## 1. Responsibility split

| CrashFlow | Your agent handler |
| --- | --- |
| Queue storage, DAG dependencies, priority | Browser / tool control |
| Task distribution, leases, heartbeats | LLM planning and prompting |
| Crash recovery, reaping, retry budgets | Tab isolation, page actions |
| Fencing tokens on every state write | Deciding what action to take |
| Task states and status API | Verification of page/effect state |
| Execution event log | Privacy of page content and secrets |

CrashFlow durably records task transitions and makes interrupted work retryable
when policy allows; a task may execute more than once. `unknown` and
`awaiting_approval` are nonterminal states, so they can remain parked until an
operator or reconciliation process acts. It does **not** guarantee exactly-once
execution of an arbitrary external action. See §7.

---

## 2. What already existed vs. what was added

The pre-integration audit found a usable core: `TaskStore`, `Worker`,
`HandlerRegistry` with in-process handlers, `ExecutionContext` with
`check()/sleep()/note()/call_external()`, retries, leases, fencing, timeouts,
crash recovery and an append-only event log. It was **not** enough for an agent
that performs non-idempotent actions, because a handler could not checkpoint
progress, pause for a human, or report "the external outcome is unknown".

Added for integration (all additive, schema v2 migrates v1 databases in place):

* durable, fenced **checkpoints** (`ctx.state`, `ctx.save_state()`);
* **uncertain-effect markers** (`ctx.begin_uncertain_effect` /
  `ctx.end_uncertain_effect`, `UncertainOutcome`) and the `unknown` state with
  explicit operator reconciliation;
* **human approval pauses** (`ctx.require_approval`, `store.approve/deny`, the
  `awaiting_approval` state, CLI `approve` / `deny`);
* **process-isolated handlers** (`register_isolated`,
  `--isolated-handler TYPE=module:function`) that can be force-killed on
  timeout, cancellation or lease loss;
* CLI `resolve`, extended `status --task`, and public exports in
  `crashflow/__init__.py`.

No existing feature was duplicated: retries, leases, timeouts, dependencies and
external calls keep working as before.

The `0.2.0-alpha` audit hardened four edges of the same contract:

* `ctx.end_uncertain_effect(effect, state)` closes the marker and persists the
  confirmed checkpoint in **one fenced transaction**, removing the crash window
  between "the action succeeded" and "the checkpoint records it";
* approval decisions are bound to the action **and** the canonical JSON of its
  exact `details`; changed content resets the request to `pending` for fresh
  human review;
* the reference `approval_publish` handler verifies a confirmed checkpoint
  before saving draft state, so recovery can never overwrite "published" with
  "draft";
* the event log stores structural metadata only — no error text,
  `UncertainOutcome.details`, checkpoint/approval/effect details or operator
  reasons — verified by canary tests.

The `0.2.0-alpha.1` audit hardened four more edges (B1–B4 in
[`DEFECTS.md`](DEFECTS.md)):

* approval decisions are fenced to the caller's current lease token, so a stale
  worker cannot resume on an approval granted to an earlier owner;
* the isolated `call_external` proxy runs the external call off the executor
  loop so timeout/cancel/lease loss still kills the child and frees the slot;
* `end_uncertain_effect()` requires a matching open marker and raises without
  writing a checkpoint when the name is wrong or missing; both marker methods
  enforce the non-empty string effect-name rule in-process and in isolated
  children;
* `Worker.run_once()` enforces heartbeat/timeouts, lease loss, reaping and
  isolated-child kills just like `run()`; it tracks every task in a claimed
  batch and reaps expired leases before claiming.

---

## 3. Public API

### Smoke-test the installed wheel

The package CI job builds the wheel, installs it into a fresh virtual
environment, and runs `scripts/wheel_agent_smoke.py` from a temporary working
directory. The check confirms Python imports CrashFlow from the installed
wheel, then exercises a local handler that saves a checkpoint, marks a
non-idempotent action uncertain, reports an unknown outcome, and resolves it
after simulated verification. It uses only temporary SQLite data and makes no
network calls.

To reproduce the check from a source checkout on Python 3.12:

```sh
python -m pip install build
python -m build --wheel --outdir dist
python -m venv /tmp/crashflow-wheel-venv
/tmp/crashflow-wheel-venv/bin/pip install dist/*.whl
mkdir -p /tmp/crashflow-wheel-smoke
cd /tmp/crashflow-wheel-smoke
/tmp/crashflow-wheel-venv/bin/python /path/to/CrashFlow/scripts/wheel_agent_smoke.py
```

The smoke script must be invoked using the virtual environment's Python and
from outside the checkout; this prevents a successful source-tree import from
masking missing wheel contents.

Import everything from the package root:

```python
from crashflow import (
    Database, TaskStore, TaskSpec, TaskState, ClaimedTask, TaskRow,
    Worker, WorkerConfig, WorkerStats,
    HandlerRegistry, default_registry, ExecutionContext,
    ApprovalDenied, ApprovalPending, UncertainOutcome,
    HandlerError, PermanentError, RetryableError, LeaseLost, TaskCancelled,
)
```

### 3.1 Python API

```python
from crashflow import Database, HandlerRegistry, TaskSpec, TaskStore, Worker, WorkerConfig

db = Database("tasks.db")
db.initialize()
store = TaskStore(db)

registry = HandlerRegistry()
registry.register("browser", my_browser_handler)            # in-process, cooperative
registry.register_isolated("browser_iso", "my_agent.handlers:browser_publish")  # killable child

store.add_task(TaskSpec(
    id="post-42",
    type="browser",
    payload={"site_db": "site.db", "text": "fake test post"},  # no secrets here!
    max_attempts=3,
    timeout_ms=60_000,
))

worker = Worker(store, registry, WorkerConfig(worker_id="w1", threads=2))
stats = worker.run()
```

`WorkerStats` exposes `claimed`, `completed`, `failed`, `cancelled`, `paused`,
`unknown`, `lease_lost`, `timeouts`, `fenced_out`, `reclaimed`, … `paused`
counts tasks that parked in `awaiting_approval`; `unknown` counts tasks parked
by `UncertainOutcome` (a handler exception that raises with an open marker is
parked inside `store.fail()` and counted as `failed`).

`Worker.run_once()` runs one reclaim pass, tracks every task in one claimed
batch, and executes the batch inline while running the same heartbeat/timeout,
cancellation/lease-loss polling, reaper and isolated-child kill support for the
duration of the call; CLI `run --once` uses threaded `run()`. Both enforce
`timeout_ms` and leases identically.

### 3.2 CLI

```bash
python -m crashflow init
python -m crashflow add --id post-42 --type browser \
  --payload '{"site_db":"site.db","text":"fake test post"}' --timeout-ms 60000
python -m crashflow run --isolated-handler browser=my_agent.handlers:browser_publish
python -m crashflow status --json
python -m crashflow status --task post-42        # includes checkpoint flag, approvals, uncertain_effects
python -m crashflow approve post-42 publish --reason "checked by human"
python -m crashflow deny post-42 publish --reason "not allowed"
python -m crashflow resolve post-42 --outcome succeeded --result '{"published": true}' --reason "verified on page"
python -m crashflow resolve post-42 --outcome failed --reason "post never appeared"
python -m crashflow resolve post-42 --outcome retry --reason "verified absent, safe to retry"
```

`--isolated-handler` may be repeated. In-process custom handlers are registered
through the Python `Worker` API; the CLI only knows the built-in handlers plus
the isolated ones you pass.

### 3.3 Task states

| State | Terminal | Meaning |
| --- | --- | --- |
| `pending` | no | waiting for dependencies or for a worker |
| `running` | no | leased by a worker |
| `awaiting_approval` | no | paused on `ctx.require_approval`; no lease, worker slot is free |
| `unknown` | no | an external action may or may not have happened; **never retried automatically** |
| `succeeded` | yes | handler returned a result |
| `failed` | yes | permanent failure or attempt budget exhausted |
| `cancelled` | yes | cancelled or approval denied |
| `blocked` | yes | a dependency failed, was cancelled or is blocked |

`verify()` checks the new invariants `awaiting_approval_without_request` and
`stale_lease` in addition to the existing ones.

---

## 4. Handler contract

A handler is `(ctx: ExecutionContext) -> result`; `result` must be
JSON-serialisable (a `dict` is recommended).

### 4.1 Context surface

Attributes: `task_id`, `task_type`, `payload`, `attempt` (failures already
recorded), `runs` (executions so far, including this one), `fencing_token`,
`idempotency_key`, `worker_id`, `lease_ms`, `state` (checkpoint), `notes`.

Methods:

* `ctx.check()` — cooperation point; raises `LeaseLost` or `TaskCancelled`.
  Call it regularly around everything that can block.
* `ctx.sleep(ms)` — sleeps in chunks and checks while sleeping.
* `ctx.note(key, value)` — attaches `_notes` to a dict result (not persisted as
  task state).
* `ctx.save_state(state=None)` / `ctx.state` — durable checkpoint (§5).
* `ctx.begin_uncertain_effect(name, details=None)` /
  `ctx.end_uncertain_effect(name, state=None)` — marker around a non-idempotent
  action; passing `state` atomically saves the confirmed checkpoint (§6). The
  name must be a non-empty string and `end_uncertain_effect` requires a matching
  open marker; otherwise it raises `HandlerError` (store: `ValueError`) without
  changing `ctx.state` or writing a checkpoint.
* `ctx.require_approval(action, details=None)` — human gate (§8).
* `ctx.call_external(operation, params, suffix="")` — idempotent external call
  through the configured `ExternalClient` (stable key derived from the task,
  fencing token attached). Not required for agents that talk to their own
  services directly. In an isolated child the call is proxied through the
  parent, which runs the external call in a daemon thread so timeout, cancel or
  lease loss can still kill the child; an abandoned call thread may keep
  running and the remote effect may still land — use receiver guarantees or an
  uncertain-effect marker for non-idempotent operations.

### 4.2 Raising

| Raised | Effect |
| --- | --- |
| any ordinary exception / `HandlerError` | retry with backoff up to `max_attempts`; if an uncertain-effect marker is open, the task is parked `unknown` instead |
| `PermanentError` | terminal `failed`, dependents `blocked`. **Only use when no external consequence can be uncertain**; a permanent failure clears markers and checkpoints |
| `UncertainOutcome(reason, details)` | parks the task `unknown` immediately (no retry). `reason` is stored on the local task row as its error; `details` is never persisted or written to the event log |
| `ApprovalDenied` | only raised by `require_approval` when a human denied |
| `LeaseLost` / `TaskCancelled` | stop work and return; the worker already knows |

### 4.3 Minimal agent handler

```python
def publish(ctx):
    site_db = ctx.payload["site_db"]
    text = ctx.payload["text"]

    ctx.check()
    # Resume after a crash: verify the page instead of trusting or repeating.
    if ctx.state.get("publish_confirmed"):
        if post_is_visible(site_db, text):
            return {"published": True, "verified": True}
        raise UncertainOutcome("checkpoint says published but post is not visible",
                               {"text": text})

    ctx.require_approval("publish", {"text": text})       # pause for a human

    ctx.begin_uncertain_effect("publish", {"text": text})
    ctx.save_state({"publish_started": True, "text": text})
    submit_post(site_db, text)                            # non-idempotent!
    # Atomic fenced write: close the marker AND save the confirmed state.
    ctx.end_uncertain_effect(
        "publish", {"publish_confirmed": True, "text": text}
    )
    return {"published": True}
```

Never split the confirmed checkpoint into a separate `save_state()` after
`end_uncertain_effect()`: a crash in between would retry with the marker closed
but without the "published" note. Pass the confirmed state to
`end_uncertain_effect` instead; `tests/agent_handlers.py` contains the full
reference implementation used by the test suite, with modes for crash-before,
crash-after-publish, crash-right-after-end, hang before/after, uncertain
outcome, approval and checkpointed page walking.

---

## 5. Checkpoints and safe resumption

* Mutate `ctx.state` and call `ctx.save_state()` at safe points (after each
  completed page/step). Passing a value replaces `ctx.state`.
* Every save is a fenced write (`WHERE state='running' AND fencing_token=?`). A
  stale worker gets `LeaseLost` and cannot overwrite a newer owner's state.
* The latest checkpoint is restored into `ctx.state` on the next claim —
  after a retry, a worker crash + lease expiry, a shutdown release, an approval
  resume, or `resolve_unknown(..., outcome="retry")`.
* `ctx.save_state()` requires a store-bound context (always true inside a
  worker); constructing `ExecutionContext` manually without a store raises
  `HandlerError`.
* `ctx.end_uncertain_effect("publish", confirmed_state)` deletes the marker and
  upserts the confirmed checkpoint in the same fenced transaction. It validates
  the checkpoint first, requires a matching open marker, and leaves `ctx.state`
  and the stored checkpoint untouched if the close fails (wrong/empty effect
  name, no open marker, stale lease); `begin_uncertain_effect()` applies the
  same non-empty string name rule and raises `HandlerError` for an invalid name
  in-process and in an isolated child. A crash before it leaves the marker open
  (task parks `unknown`); a crash after it finds the confirmed checkpoint
  already durable (next attempt verifies). This removes the old crash window
  between `end_uncertain_effect()` and a separate `save_state()`. Closing the
  marker without passing `state` still has that window — pass the confirmed
  state whenever the outcome is known.
* On recovery, verify a confirmed checkpoint **before** writing any draft or
  intermediate state. The reference `approval_publish()` checks
  `publish_confirmed` and the external page first; overwriting a confirmed
  checkpoint with draft state would republish.
* Checkpoints are stored locally in the `checkpoints` table, never in the event
  log, and are deleted when the task reaches `succeeded`, `failed` or
  `cancelled`, when a task is denied, or when `store.requeue()` is allowed to
  reset it. `resolve_unknown(retry)` intentionally keeps the checkpoint.
  `requeue()` refuses `unknown` tasks and any target with an open uncertain
  marker, so it cannot silently discard a checkpoint or marker that still
  describes a possible external effect.

Checkpointing progress is necessary but not sufficient: after a crash the
handler must still **verify external state** before trusting its own checkpoint
or repeating a non-idempotent action.

---

## 6. Unknown external outcomes (no blind retry)

Ordinary web sites and APIs do not support idempotency keys. For a
non-idempotent action, bracket it with a marker:

```python
ctx.begin_uncertain_effect("publish", {"text": text})
# ... perform the action ...
# Outcome is now known: close the marker and record the confirmation atomically.
ctx.end_uncertain_effect(
    "publish", {"publish_confirmed": True, "text": text}
)
```

Passing the confirmed state is what closes the crash window: the marker
deletion and checkpoint upsert are one conditional fenced write. A crash
before it leaves the marker open and parks `unknown`; a crash after it leaves
the confirmed checkpoint in place so the retry verifies instead of reposting.
A real child-process test (`crash_after_end`) kills the process immediately
after this write and asserts exactly one publication.

This is different from ordinary retry with a cooperative idempotent receiver.
For that path, CrashFlow may retry or reclaim a task and present the same stable
idempotency key; the receiver must deduplicate the request and return its stored
result. For an action protected by an open uncertain-effect marker, CrashFlow
does not automatically retry, even if the task has attempts remaining. The
marker means the effect may already have happened and must be reconciled first.

While a marker is open, CrashFlow will not retry the task:

| Event while marker is open | Result |
| --- | --- |
| handler raises a retryable exception | task parked `unknown`; no attempt consumed |
| worker times out or is killed and lease expires | reaper parks `unknown` (`reason: lease_expired`) |
| worker shuts down and releases mid-action | parked `unknown` (`reason: released`) |
| handler raises `UncertainOutcome` | parked `unknown` |
| task is cancelled | `cancelled` (operator's explicit intent), markers cleared |
| `requeue()` requested | refused while the task is `unknown` or any target has an open marker |

`requeue()` also refuses `running` tasks unless `--force` / `force=True` is
passed explicitly. Forcing clears the old owner/token immediately, but the
old worker is fenced out only at its next heartbeat or write, so it can
overlap a new attempt and an in-flight non-idempotent effect may still land:
force only when the effect is idempotent or the operator knows the worker is
gone.

An `unknown` task is never claimed by any worker, regardless of time. Its
markers stay in place until an operator or application-specific reconciliation
code checks the external system and resolves it (or explicitly cancels it).
The verifier should confirm
the exact action and target using the marker details, task payload/checkpoint,
and authoritative external state; CrashFlow cannot perform that check itself.
For example, when recovering a draft creation, look it up by a preassigned
stable draft ID if the service supports one, or consult an authoritative record
for the exact account, destination, and content identifier. A missing match in
a UI search is not proof that the draft is absent: the view may be delayed,
filtered, or incomplete.
Resolve `succeeded` if the effect is present, `failed` if the outcome is known
to have failed and should not be retried, and `retry` only after verifying the
effect is absent or otherwise establishing that a repeat is safe. A retry
resolution authorizes execution; it does not itself verify absence or prevent
a duplicate. Example:

```python
store.resolve_unknown("post-42", outcome="succeeded", result={"published": True},
                      reason="verified on page")
store.resolve_unknown("post-42", outcome="failed", reason="post never appeared")
store.resolve_unknown("post-42", outcome="retry", reason="verified absent, safe to retry")
```

* `succeeded` → `succeeded`, dependents unblocked, markers/checkpoint cleared.
* `failed` → `failed` with `reason`, dependents blocked, markers/checkpoint cleared.
* `retry` → `pending`, markers deleted, checkpoint kept, `cancel_requested` and
  stale `error` cleared, claimable immediately; the handler must still verify
  its checkpoint/external state before repeating a non-idempotent action.

Only an `unknown` task can be resolved (otherwise `InvalidTask`); an unknown
outcome must be `succeeded`, `failed` or `retry` (otherwise `ValueError`).
`uncertain_effects(task_id)` / `status --task` list the pending markers.

If the handler closes the marker with `end_uncertain_effect()` before failing
(e.g. the site definitively rejected the request), normal retry policy applies.
The effect name must match an open marker exactly: closing a typo or an effect
that was already closed raises `HandlerError` (store: `ValueError`), does not
write a checkpoint, and leaves any open marker in place; the handler's
exception path then parks the task `unknown` because that marker is still open.

---

## 7. What CrashFlow does and does not guarantee

**Does:**

* A task is never lost and never runs with an unmet dependency.
* A stale worker can never write task state (fencing on every write) and
  cannot resume from an approval granted to another owner: `require_approval`
  checks the decision only under the current `running` lease token, otherwise
  it hits the fenced request path and raises `LeaseLost`.
* A task whose non-idempotent action was in flight when anything went wrong is
  parked `unknown`, not retried.
* `end_uncertain_effect(effect, state)` makes closing the marker and saving the
  confirmed checkpoint one atomic fenced write, so a crash cannot land between
  "action confirmed" and "checkpoint says so"; a close without a matching open
  marker raises and writes nothing.
* Checkpoints, approvals and markers are cleaned up on terminal transitions and
  their contents never appear in the event log (only structural metadata such
  as names, fixed reason codes and counters appears).

**Does not:**

* Undo an external action that already happened.
* Know whether a publish/charge/delete reached the remote side.
* Provide exactly-once against an arbitrary external service.

CrashFlow's task state becomes effectively-once for external effects only when
the receiver honours the contract in [`LIMITATIONS.md`](LIMITATIONS.md) §1
(idempotency by key, atomic effect+key, durable key, monotonic fencing, safe to
lose the response). For ordinary sites that do not support such a contract, the
correct pattern is the one above: verify page state after a crash, marker →
`unknown` → human/reconciliation resolution. Never use `ctx.call_external` for a
non-idempotent endpoint that ignores idempotency keys.

---

## 8. Human approval pauses

```python
ctx.require_approval("publish", {"text": text})   # details are for the operator
```

* First call moves the task to `awaiting_approval`, clears owner/lease/fencing
  so no worker slot or lease is held, records a pending approval row and raises
  `ApprovalPending`; the worker unwinds.
* A waiting task does not keep workers polling (`is_idle()` returns true) and
  its dependents stay `pending`.
* `store.approve(task_id, action, reason=...)` → task returns to `pending`
  preserving its checkpoint; the next run calls `require_approval` again, gets
  `"approved"` and continues. Approving twice returns `False`.
* `store.deny(task_id, action, reason=...)` → approval `"denied"`, task
  `cancelled`, checkpoint/approvals/markers cleared, dependents `blocked`.
* `require_approval` raises `ApprovalDenied` when it sees a denied decision.
* `require_approval` consults `approval_decision(..., fencing_token=<current>)`,
  which returns a decision only while the task is still `running` under that
  exact token. A worker whose lease expired and was reclaimed (even after an
  approval was granted for the earlier attempt) sees no decision; it falls
  through to the fenced `request_approval`, gets fenced out and raises
  `LeaseLost` instead of resuming. In an isolated handler the parent observes
  the fenced request and kills the child. Store/operator inspection may call
  `approval_decision` without a token as a read-only helper.
* CLI: `python -m crashflow approve|deny ID ACTION [--reason ...]`.
* Approval decisions are per `(task_id, action)` **and** the canonical JSON of
  the `details` passed to `require_approval`. Omitting `details` means `{}`
  and is always compared too — it is never a wildcard, in-process or isolated.
  An approval granted for content A or destination A never authorises content
  B or destination B under the same action name: on a mismatch the previous
  decision is ignored and the request is reset to `pending` for fresh human
  review. Put the exact operation, destination and a stable content
  identifier/digest into `details`; keep them deterministic so an identical
  request matches its own approval.
* A cancellation request that lands before `request_approval` or `mark_unknown`
  wins: the task transitions to `cancelled` (dependents blocked) instead of
  parking in `awaiting_approval`/`unknown` with a leftover cancel flag.
* Operator `reason` strings are kept only on local rows (approval/task error);
  they are never written to the event log.

The approval decision must be made on **verified facts**, not on an unverified
checkpoint: an operator approving `publish` after a crash should first check
whether the post already exists (see the reference handler). On resume, check
the confirmed checkpoint and verify external state *before* saving any draft
state.

---

## 9. Force-stopping a hung handler

An in-process Python handler cannot be safely killed: a thread blocked in a
browser driver or socket ignores `ctx.check()` until it returns, and its result
is only fenced (discarded) when it eventually arrives. That is fine for state
correctness but wastes a worker thread.

Register the handler as **process-isolated** to make stopping real:

```python
registry.register_isolated("browser", "my_agent.handlers:browser_publish")
```

```bash
python -m crashflow run --isolated-handler browser=my_agent.handlers:browser_publish
```

The handler function is unchanged: it runs in `python -c` child process and
receives a proxy context that forwards `check`, `sleep`, `save_state`,
`call_external`, `begin/end_uncertain_effect` and `require_approval` to the
parent over a line-delimited JSON pipe. The database is still mutated only by
the parent through fenced store calls. Handler `print()` output is redirected to
stderr, so it cannot corrupt the protocol.

On timeout, cancellation or lease loss the parent loop (which polls the lease
every ~50 ms) calls `proc.kill()` on the child, even if it is blocked inside a
browser call. Cancellation and lease loss observed in the parent are re-raised
out of that loop rather than sent to the child, so the child is killed
immediately without a catchable cancellation frame (`ApprovalDenied` from
`require_approval` is still forwarded as a handler-visible error). A fenced
store call proxied from the child also marks the local lease lost and aborts
the parent loop immediately, killing the child instead of sending `LeaseLost`
back where a handler could catch and swallow it.

A proxied `ctx.call_external()` does not block that parent loop: the parent
runs the external client call in a daemon thread and waits on its outcome while
continuing to poll lease loss and child liveness every ~50 ms. On timeout,
cancellation, lease loss or child exit the child is killed and the executor
slot freed even if the external call is still blocked. The abandoned daemon
thread cannot be force-killed from Python and may return later; its result is
discarded, and if the call reached the remote service the effect may already
have happened. Receiver guarantees and the uncertain-effect marker pattern
below are still required.

**Fencing is not stopping.** A fencing token only removes a stale worker's
right to write task state. It does not stop, undo or recall an external action
that was already sent or is being performed by another process. Force-killing
the handler child stops the local handler; the remote effect and any
grandchild processes it spawned (for example a browser subprocess) are outside
CrashFlow's control. That is exactly why non-idempotent actions must use the
marker/`unknown`/verification pattern of §6:

* kill during an open marker → task parks `unknown`, never retried;
* kill after `end_uncertain_effect(effect, state)` → marker closed and the
  confirmed checkpoint is already durable in the same transaction, so retry is
  safe because the handler verifies it.

Limits of force-stop, stated honestly:

* `proc.kill()` kills the direct child only; it does not kill grandchildren.
  The handler (agent) is responsible for not leaking subprocesses it spawns.
* A proxied external call aborted by timeout/cancel/lease loss leaves a
  parent-side daemon thread blocked in the client call until that call returns
  or is cancelled by the client; CrashFlow discards its result and frees the
  worker slot, but cannot forcibly stop the thread or recall a request that
  already reached the external service.
* If the **worker process itself** is hard-killed (`SIGKILL` / `os._exit`), the
  isolated child is orphaned; it terminates on its next RPC/`ctx.check()` when
  the pipe is gone, but a child that never checks may linger until the OS or
  service manager cleans it up. CrashFlow does not install job objects or
  process groups.
* In-process handlers remain cooperative only.

---

## 10. Privacy rules for handlers

CrashFlow persists task payloads, checkpoints, approval details, uncertain
effect details, error strings and results in its local database. The **event
log** is stricter and records structural metadata only. Therefore:

* Never put passwords, API keys, cookies, session tokens, personal data or
  private links into `payload`, `ctx.state`/`save_state`, approval `details`,
  uncertain-effect `details`, exception messages or results — they are stored
  unencrypted in the SQLite file and visible via `status --task`.
* Only opaque local credentials typed by the agent itself (e.g. WebHands
  `type_secret`) may touch secret values; secret values must never be sent to
  CrashFlow.
* Event log entries contain only structural metadata: event names, task/worker
  ids, action/effect names, fixed reason codes (`handler_failed`,
  `lease_expired`, `released`, `uncertain_outcome`, `max_reclaims`, …),
  counts and delays. They never contain handler error strings,
  `UncertainOutcome.details`, checkpoint/approval/effect details, results or
  operator reasons. Canary tests assert none of these leak into `events()`.
* Local task `error`, approval `reason`/`details` and `uncertain_effects`
  details are for the operator (`status --task`) and reconciliation only; treat
  them as non-sensitive descriptors such as the action name and a
  fake/redacted target.
* Use fake data in tests; do not connect real accounts until the agent's own
  security tests pass.
* Protect the SQLite file like any local state file; it is not encrypted.

---

## 11. Integration test coverage

The suite simulates a browser agent against a tiny non-idempotent SQLite "site"
that inserts a new row on every publish (`tests/agent_handlers.py`):

| Test file | Covers |
| --- | --- |
| `tests/test_checkpoints_approvals.py` | checkpoint fencing/restore/cleanup, retry resume, approval pause/approve/deny/cancel, approval content binding (including omitted/empty details), changed-content re-approval, fenced approval decisions (store, in-process stale worker), cancel-aware approval transitions and atomic approve/deny, confirmed-checkpoint-before-draft recovery, privacy canaries |
| `tests/test_uncertain_effects.py` | fail/timeout/reclaim/release with open marker → `unknown`, no retries, persisted reclaim count, cancel-aware unknown parking, resolve succeeded/failed/retry clearing flags/errors, `UncertainOutcome`, requeue refusal for unknown/running/open markers, cleared marker retries normally, atomic end+checkpoint fencing/validation, strict matching-marker close (store and context), invalid effect-name begin rejected in context, event-log privacy canaries |
| `tests/test_isolated_handlers.py` | real child processes: happy path, noisy stdout, proxied external calls, non-blocking external-call timeout and cancellation killing and freeing the executor, timeout/cancel/lease-loss force kill, `run_once()` timeout/kill, fenced proxied write kills a child that catches `LeaseLost`, stale isolated worker cannot resume on an old approval, approval pause/resume and content binding, wrong effect close parks `unknown` without checkpoint, invalid effect-name begin rejected, crash after publish, real crash right after atomic end (retry verifies, no duplicate), approval crash recovery, checkpoint resume after crash |
| `tests/test_agent_integration.py` | CLI end-to-end with worker processes hard-killed mid-publish and mid-page-walk, reaper parking `unknown`, approval round-trip and denial, resolve outcomes |

All four files run in the default CI test step (they are deliberately not
marked `crash`), and use fake data only.

---

## 12. Versioning and compatibility

* Storage schema is version 2; opening a version 1 database migrates it
  additively in place (new tables only, no data rewrite).
* Public symbols are exported from `crashflow/__init__.py`. `TaskStore`,
  `Worker`, `HandlerRegistry`, `ExecutionContext` and the error classes are the
  supported integration surface; internal modules may change before 1.0.
* `0.2.0-alpha` (`0.2.0a0` on PyPI) is the first release containing this
  integration surface. `0.2.0-alpha.1` (`0.2.0a1` on PyPI) is the follow-up
  release containing the `0.2.0-alpha` audit fixes. `0.2.0-alpha.2`
  (`0.2.0a2`) contains the `0.2.0-alpha.1` audit fixes (B1–B4) and the PR #5
  self-audit follow-ups (C1–C4): fenced approval decisions, non-blocking
  isolated external proxy, strict matching-marker close and `run_once()` parity
  (full-batch lease tracking, pre-claim reclaim and isolated kill path).
* While on `0.x`, minor versions may still change the CLI and storage schema;
  changes are recorded in [`CHANGELOG.md`](../CHANGELOG.md).

### Operator review

Run `python -m crashflow status --task post-42 --review` to see the unresolved
action, its UTC start time, and optional `target` and `content_key` identifiers
recorded by the integration. Use only non-sensitive identifiers for those fields.
This view does not include raw payloads or arbitrary action details. It does not
check the receiver, resolve the task, or authorize a retry.

Check the authoritative receiver for the exact expected effect. One verified
match supports resolution as succeeded. No match supports a retry only if the
check is authoritative and the original write cannot still arrive. Multiple
matches, an incomplete search, or a timeout mean stop and ask an operator;
keep the task unknown rather than retrying automatically.
