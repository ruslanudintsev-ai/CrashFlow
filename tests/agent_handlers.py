"""Reference "browser agent" handlers used by the integration tests.

These handlers deliberately imitate the hard parts of a real browser agent
such as WebHands without depending on a browser, an LLM or any external
service:

* the target "site" is a tiny SQLite table with **no** idempotency support —
  every publish inserts a new row, exactly like an ordinary web site;
* handlers use the documented CrashFlow integration pattern: checkpoint state,
  :meth:`ExecutionContext.begin_uncertain_effect` around the non-idempotent
  action, ``require_approval`` before publishing, and explicit verification of
  page state before trusting a previous attempt;
* some modes terminate the process hard (``os._exit``) or hang forever to
  emulate crashes and wedged browser calls.

All data used here is fake test data.
"""

from __future__ import annotations

import os
import sqlite3
import sys
import time
from pathlib import Path

from crashflow.context import ExecutionContext
from crashflow.errors import HandlerError, LeaseLost, UncertainOutcome

# ------------------------------------------------------------------ fake site


def _connect(site_db: str) -> sqlite3.Connection:
    conn = sqlite3.connect(site_db, timeout=30.0, isolation_level=None)
    conn.execute("PRAGMA busy_timeout = 30000")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def site_publish(site_db: str, text: str) -> None:
    """Non-idempotent publish: every call creates a new post row."""
    conn = _connect(site_db)
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS posts ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "text TEXT NOT NULL,"
            "created_at INTEGER NOT NULL)"
        )
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO posts(text, created_at) VALUES (?, ?)",
            (text, int(time.time() * 1000)),
        )
        conn.execute("COMMIT")
    finally:
        conn.close()


def site_posts(site_db: str) -> list[str]:
    if not os.path.exists(site_db):
        return []
    conn = _connect(site_db)
    try:
        try:
            rows = conn.execute("SELECT text FROM posts ORDER BY id").fetchall()
        except sqlite3.OperationalError:
            return []
        return [row[0] for row in rows]
    finally:
        conn.close()


def site_count(site_db: str, text: str) -> int:
    return site_posts(site_db).count(text)


def site_verify(site_db: str, text: str) -> bool:
    """Independent verification: is the post visible on the page?"""
    return text in site_posts(site_db)


def _write_pid(ctx: ExecutionContext) -> None:
    pid_file = ctx.payload.get("pid_file")
    if pid_file:
        Path(pid_file).write_text(str(os.getpid()), encoding="utf-8")


def _signal_ready(ctx: ExecutionContext) -> None:
    ready = ctx.payload.get("ready_file")
    if ready:
        Path(ready).write_text("ready", encoding="utf-8")


def _wait_for_go(ctx: ExecutionContext, go_file: str | None) -> None:
    while not (go_file and os.path.exists(go_file)):
        ctx.check()
        time.sleep(0.01)


# ---------------------------------------------------------- publish handler


def browser_publish(ctx: ExecutionContext) -> dict:
    """Publish a text to a non-idempotent site, safely across crashes.

    ``mode`` selects the failure scenario; ``ok`` is the happy path.
    """
    site_db = str(ctx.payload["site_db"])
    text = str(ctx.payload["text"])
    mode = str(ctx.payload.get("mode", "ok"))

    ctx.check()
    if ctx.state.get("publish_confirmed"):
        # A previous attempt recorded that it published. Verify the page instead
        # of trusting the state or blindly repeating the action.
        if site_verify(site_db, text):
            return {"published": True, "verified": True}
        raise UncertainOutcome(
            "checkpoint says published but the post is not visible", {"text": text}
        )

    if mode == "crash_before_publish" and ctx.runs == 1:
        _write_pid(ctx)
        os._exit(137)

    if mode == "raise_after_clear" and ctx.runs == 1:
        # The site rejected the request before applying it, so the marker is
        # closed and the ordinary retry policy is safe.
        ctx.begin_uncertain_effect("publish", {"text": text})
        ctx.end_uncertain_effect("publish")
        raise HandlerError("site rejected the request before applying it")

    if mode == "raise_with_marker" and ctx.runs == 1:
        ctx.begin_uncertain_effect("publish", {"text": text})
        ctx.save_state({"publish_started": True, "text": text})
        raise HandlerError("browser connection dropped mid-publish")

    if mode == "uncertain" and ctx.runs == 1:
        raise UncertainOutcome(
            "page state could not be read after submit", {"text": text}
        )

    # Non-idempotent action: announce it before touching the site.
    ctx.begin_uncertain_effect("publish", {"text": text})
    ctx.save_state({"publish_started": True, "text": text})

    if mode == "hang_after_publish":
        _write_pid(ctx)
        site_publish(site_db, text)
        _signal_ready(ctx)
        _wait_for_go(ctx, ctx.payload.get("go_file"))
        ctx.end_uncertain_effect("publish", {"publish_confirmed": True, "text": text})
        return {"published": True}

    if mode == "hang_before_publish":
        _write_pid(ctx)
        _signal_ready(ctx)
        _wait_for_go(ctx, ctx.payload.get("go_file"))

    if mode == "crash_after_begin" and ctx.runs == 1:
        _write_pid(ctx)
        os._exit(137)

    if mode == "crash_after_publish":
        _write_pid(ctx)
        site_publish(site_db, text)
        os._exit(137)

    site_publish(site_db, text)
    # Closing the marker and recording the confirmed state is one atomic
    # fenced write, so a crash cannot land between the two.
    ctx.end_uncertain_effect("publish", {"publish_confirmed": True, "text": text})
    if mode == "crash_after_end" and ctx.runs == 1:
        _write_pid(ctx)
        os._exit(137)
    return {"published": True, "text": text}


def approval_publish(ctx: ExecutionContext) -> dict:
    """Save a draft, wait for human approval, then publish exactly once."""
    site_db = str(ctx.payload["site_db"])
    text = str(ctx.payload["text"])
    mode = str(ctx.payload.get("mode", "ok"))
    ctx.check()
    draft = ctx.state.get("draft", text)
    # Verification comes before any checkpoint write: a retry after a confirmed
    # publish must never overwrite the confirmed state with a draft.
    if ctx.state.get("publish_confirmed"):
        if site_verify(site_db, text):
            return {"published": True, "verified": True, "draft": draft}
        raise UncertainOutcome(
            "checkpoint says published but the post is not visible", {"text": text}
        )
    ctx.save_state({"draft": draft, "stage": "draft"})
    ctx.require_approval("publish", {"text": text})
    ctx.begin_uncertain_effect("publish", {"text": text})
    site_publish(site_db, text)
    ctx.end_uncertain_effect(
        "publish", {"draft": draft, "stage": "published", "publish_confirmed": True}
    )
    if mode == "crash_after_publish":
        _write_pid(ctx)
        os._exit(137)
    return {"published": True, "draft": draft}


def checkpoint_steps(ctx: ExecutionContext) -> dict:
    """Walk through pages, checkpointing after each one; crash maybe mid-way."""
    log_file = str(ctx.payload["log_file"])
    steps = list(ctx.payload["steps"])
    crash_on_step = ctx.payload.get("crash_on_step")
    done = int(ctx.state.get("done", 0))
    while done < len(steps):
        ctx.check()
        if crash_on_step == done and ctx.runs == 1:
            _write_pid(ctx)
            os._exit(137)
        with open(log_file, "a", encoding="utf-8") as fh:
            fh.write(steps[done] + "\n")
        done += 1
        ctx.state["done"] = done
        ctx.save_state()
    return {"done": done, "steps_done": done}


def noisy_handler(ctx: ExecutionContext) -> dict:
    """Writes to stdout/stderr; protocol integrity must survive it."""
    print("noisy stdout line that must not corrupt the protocol", flush=True)
    print("noisy stderr line", file=sys.stderr, flush=True)
    ctx.check()
    ctx.note("from_child", True)
    ctx.save_state({"noisy": True})
    return {"ok": True}


def catch_lease_lost_and_continue(ctx: ExecutionContext) -> dict:
    """Try to swallow LeaseLost from a fenced write and keep doing side effects."""
    side_file = str(ctx.payload["side_file"])
    _signal_ready(ctx)
    go_file = ctx.payload.get("go_file")
    while not (go_file and os.path.exists(go_file)):
        time.sleep(0.01)
    try:
        ctx.save_state({"stage": "after_fence"})
    except LeaseLost:
        pass
    Path(side_file).write_text("continued", encoding="utf-8")
    return {"continued": True}


def hang_forever_isolated(ctx: ExecutionContext) -> dict:
    """Never returns and never calls ctx.check(): only an OS kill stops it."""
    _write_pid(ctx)
    _signal_ready(ctx)
    while True:
        time.sleep(0.02)


def hang_with_marker(ctx: ExecutionContext) -> dict:
    """Hangs silently while a non-idempotent publish marker is open."""
    _write_pid(ctx)
    ctx.begin_uncertain_effect("publish", {"text": str(ctx.payload.get("text", ""))})
    _signal_ready(ctx)
    while True:
        time.sleep(0.02)


def checkpoint_then_raise(ctx: ExecutionContext) -> dict:
    """Checkpoint before a retryable failure to prove state survives retries."""
    ctx.save_state({"attempts_seen": list(ctx.state.get("attempts_seen", [])) + [ctx.runs]})
    ctx.check()
    if ctx.runs < 2:
        raise HandlerError("transient failure after checkpoint")
    return {"state": ctx.state}


def approval_gated_side_effect(ctx: ExecutionContext) -> dict:
    """Pause for approval, with optional per-worker file gates around it.

    Gates let a test hold one worker before ``require_approval`` and another
    after the approved decision, without the handler calling ``ctx.check()``
    (simulating work blocked outside CrashFlow while its lease is reclaimed).
    """
    text = str(ctx.payload["text"])
    worker = ctx.worker_id
    before = (ctx.payload.get("gate_before") or {}).get(worker)
    if before:
        Path(str(before) + ".ready").write_text(str(os.getpid()), encoding="utf-8")
        while not os.path.exists(before):
            time.sleep(0.01)
    ctx.require_approval("publish", {"text": text})
    after = (ctx.payload.get("gate_after") or {}).get(worker)
    if after:
        Path(str(after) + ".approved").write_text(str(os.getpid()), encoding="utf-8")
        while not os.path.exists(after):
            time.sleep(0.01)
    side = ctx.payload.get("side_file")
    if side:
        with open(side, "a", encoding="utf-8") as fh:
            fh.write(worker + "\n")
    return {"worker": worker, "text": text}


def call_external_then_mark(ctx: ExecutionContext) -> dict:
    """Call the configured external client, then write a post-call marker."""
    _write_pid(ctx)
    _signal_ready(ctx)
    ctx.call_external("slow", {"tag": str(ctx.payload.get("text", "fake"))})
    after = ctx.payload.get("after_file")
    if after:
        Path(after).write_text("returned", encoding="utf-8")
    return {"called": True}


def slow_isolated_handler(ctx: ExecutionContext) -> dict:
    """Sleep without checking the lease, then record that it finished."""
    _write_pid(ctx)
    _signal_ready(ctx)
    time.sleep(float(ctx.payload.get("seconds", 1.2)))
    finished = ctx.payload.get("finished_file")
    if finished:
        Path(finished).write_text("finished", encoding="utf-8")
    return {"finished": True}


def close_wrong_effect(ctx: ExecutionContext) -> dict:
    """Begin a marker, then try to close a different/unknown effect name."""
    ctx.begin_uncertain_effect("publish", {"text": "fake"})
    ctx.end_uncertain_effect("pubish", {"publish_confirmed": True})
    return {"closed": True}


def begin_effect_from_payload(ctx: ExecutionContext) -> dict:
    """Try to open a marker using the raw payload value as the effect name."""
    ctx.begin_uncertain_effect(ctx.payload.get("effect"))
    return {"started": True}
