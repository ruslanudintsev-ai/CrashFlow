#!/usr/bin/env python3
"""CrashFlow live demo: run a DAG, hard-kill a worker mid-task, watch recovery.

Everything here is real: real worker subprocesses, a real SQLite database in a
temporary directory, a real hard kill and a real lease expiry. Pass ``--svg
PATH`` to render the timeline of the run from the recorded event log.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from xml.sax.saxutils import escape

REPO_ROOT = Path(__file__).resolve().parent.parent

TASKS = [
    {"id": "extract", "type": "compute", "payload": {"iterations": 4000, "seed": "demo"}},
    {"id": "transform", "type": "compute", "deps": ["extract"], "payload": {"iterations": 4000}},
    {
        "id": "charge",
        "type": "external",
        "deps": ["transform"],
        "payload": {
            "operation": "credit",
            "params": {"account": "customer-42", "amount": 100},
        },
    },
    {"id": "notify", "type": "noop", "deps": ["charge"]},
    {"id": "archive", "type": "sleep", "payload": {"ms": 4000}, "priority": -5},
]
KILLED = "archive"
LEASE_MS = 1500
HEARTBEAT_MS = 300

FINAL_EVENTS = {"succeeded", "failed", "cancelled", "blocked"}
PALETTE = {
    "pending": "#cbd5e1",
    "running": "#3b82f6",
    "orphan": "#f59e0b",
    "succeeded": "#22c55e",
}


class DemoError(RuntimeError):
    pass


class Painter:
    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled

    def _wrap(self, code: str, text: str) -> str:
        if not self.enabled:
            return text
        return f"\033[{code}m{text}\033[0m"

    def step(self, at: float, text: str) -> None:
        print(f"{self._wrap('2', f'[{at:5.2f}s]')} {text}", flush=True)

    def info(self, at: float, text: str) -> None:
        self.step(at, self._wrap("36", text))

    def warn(self, at: float, text: str) -> None:
        self.step(at, self._wrap("33", text))

    def kill(self, at: float, text: str) -> None:
        self.step(at, self._wrap("1;31", text))

    def ok(self, at: float, text: str) -> None:
        self.step(at, self._wrap("1;32", text))


# ------------------------------------------------------------------- plumbing


def _env() -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    return env


def _cli(*args: str) -> str:
    proc = subprocess.run(
        [sys.executable, "-m", "crashflow", *args],
        cwd=str(REPO_ROOT),
        env=_env(),
        capture_output=True,
        text=True,
        timeout=180,
    )
    if proc.returncode != 0:
        raise DemoError(
            f"crashflow {' '.join(args)} exited {proc.returncode}: {proc.stderr.strip()}"
        )
    return proc.stdout


def _spawn_worker(db: Path, ext: Path, worker_id: str, *, once: bool) -> subprocess.Popen:
    cmd = [
        sys.executable,
        "-m",
        "crashflow",
        "run",
        "--db",
        str(db),
        "--worker-id",
        worker_id,
        "--external",
        str(ext),
        "--threads",
        "1",
        "--batch",
        "1",
        "--lease-ms",
        str(LEASE_MS),
        "--heartbeat-ms",
        str(HEARTBEAT_MS),
        "--reap-ms",
        "100",
        "--poll-ms",
        "30",
        "--shutdown-grace-ms",
        "200",
    ]
    if once:
        cmd.append("--once")
    return subprocess.Popen(
        cmd,
        cwd=str(REPO_ROOT),
        env=_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _events(db: Path, task_id: str | None = None) -> list[dict]:
    if not db.exists():
        return []
    try:
        conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
    except sqlite3.Error:
        return []
    conn.row_factory = sqlite3.Row
    try:
        if task_id is None:
            rows = conn.execute("SELECT * FROM events ORDER BY seq").fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM events WHERE task_id = ? ORDER BY seq", (task_id,)
            ).fetchall()
        return [dict(r) for r in rows]
    except sqlite3.Error:
        return []
    finally:
        conn.close()


def _wait(predicate, timeout: float, what: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.02)
    raise DemoError(f"timed out waiting for {what}")


def _find(
    events: list[dict], task_id: str, event: str, worker_id: str | None = None
) -> dict | None:
    for item in events:
        if (
            item["task_id"] == task_id
            and item["event"] == event
            and (worker_id is None or item["worker_id"] == worker_id)
        ):
            return item
    return None


# ----------------------------------------------------------------------- demo


def run_demo(painter: Painter, workdir: Path, svg_path: Path | None) -> int:
    db = workdir / "crashflow.db"
    ext = workdir / "external.db"
    started = time.monotonic()

    def at() -> float:
        return time.monotonic() - started

    painter.info(at(), f"working directory: {workdir}")
    _cli("--db", str(db), "init")
    for task in TASKS:
        args = ["--db", str(db), "add", "--id", task["id"], "--type", task["type"]]
        if task.get("deps"):
            args += ["--deps", ",".join(task["deps"])]
        if task.get("payload"):
            args += ["--payload", json.dumps(task["payload"])]
        if "priority" in task:
            args += [f"--priority={task['priority']}"]
        _cli(*args)
    painter.step(
        at(),
        "queued DAG: extract -> transform -> charge (external credit) -> notify;"
        " archive (4 s sleep, independent)",
    )

    worker_a = _spawn_worker(db, ext, "worker-A", once=False)
    worker_b: subprocess.Popen | None = None
    painter.info(
        at(),
        f"started worker-A (pid {worker_a.pid}), lease {LEASE_MS} ms,"
        f" heartbeat {HEARTBEAT_MS} ms",
    )
    try:
        claimed_a = _wait(
            lambda: _find(_events(db), KILLED, "claimed", "worker-A"),
            60,
            "worker-A to claim archive after finishing the chain",
        )
        painter.step(
            at(),
            f"worker-A claimed {KILLED} (fencing_token {claimed_a['fencing_token']})"
            " and started sleeping 4 s",
        )
        time.sleep(0.4)  # make sure the handler is genuinely mid-task
        if worker_a.poll() is not None:
            raise DemoError("worker-A exited before it could be killed")
        worker_a.kill()
        worker_a.wait(timeout=30)
        kill_ts = int(time.time() * 1000)
        painter.kill(
            at(), f"hard-killed worker-A (pid {worker_a.pid}) mid-sleep - no cleanup, no release"
        )

        status = json.loads(_cli("--db", str(db), "status", "--json"))
        running = next(row for row in status["running"] if row["id"] == KILLED)
        remaining = max(0, running["lease_expires_at"] - kill_ts)
        painter.warn(
            at(),
            f"status: {KILLED} still 'running', owner={running['owner']},"
            f" token={running['fencing_token']}, lease left ~{remaining} ms",
        )

        worker_b = _spawn_worker(db, ext, "worker-B", once=True)
        painter.info(at(), f"started worker-B (pid {worker_b.pid}) with --once")

        _wait(
            lambda: _find(_events(db), KILLED, "lease_expired_reclaimed"),
            30,
            "the expired lease to be reclaimed",
        )
        painter.warn(at(), "lease expired -> worker-B reaped the orphaned task")
        claimed_b = _wait(
            lambda: _find(_events(db), KILLED, "claimed", "worker-B"),
            30,
            "worker-B to claim archive",
        )
        painter.step(
            at(),
            f"worker-B claimed {KILLED} (fencing_token {claimed_b['fencing_token']})"
            " and re-ran the handler",
        )
        _wait(
            lambda: _find(_events(db), KILLED, "succeeded", "worker-B"),
            60,
            "worker-B to finish archive",
        )
        painter.ok(at(), f"worker-B completed {KILLED}: result={{\"slept_ms\": 4000}}")

        out_b, err_b = worker_b.communicate(timeout=60)
        if worker_b.returncode != 0:
            raise DemoError(f"worker-B exited {worker_b.returncode}: {err_b.strip()}")
        stats_b = json.loads(out_b.strip().splitlines()[-1])
        painter.info(
            at(),
            f"worker-B exited 0: reclaims={stats_b['reclaims']} claimed={stats_b['claimed']}"
            f" completed={stats_b['completed']}",
        )
    finally:
        if worker_a.poll() is None:  # pragma: no cover - defensive
            worker_a.kill()
            worker_a.wait(timeout=10)
        if worker_b is not None and worker_b.poll() is None:  # pragma: no cover
            worker_b.kill()
            worker_b.wait(timeout=10)

    events = _events(db)
    verify = json.loads(_cli("--db", str(db), "verify", "--external", str(ext)))
    audit = verify.get("external_audit", {})
    counts = json.loads(_cli("--db", str(db), "status", "--json"))["counts"]

    painter.step(at(), f"event log for {KILLED}:")
    t0 = events[0]["ts"] if events else 0
    for item in (e for e in events if e["task_id"] == KILLED):
        detail = ""
        if item["detail"]:
            try:
                detail = " " + json.dumps(json.loads(item["detail"]))
            except ValueError:  # pragma: no cover - defensive
                detail = ""
        rel = (item["ts"] - t0) / 1000.0
        print(
            f"           +{rel:5.2f}s {item['event']:<24} {item['worker_id'] or '-':<9}"
            f" token={item['fencing_token']}{detail}",
            flush=True,
        )
    painter.ok(
        at(),
        f"external audit: effects={audit.get('effects')}"
        f" duplicate_effects={audit.get('duplicate_effects')}"
        f" missing={audit.get('missing_effects')} ledger={audit.get('ledger')}",
    )
    shown = {k: counts[k] for k in ("succeeded", "failed", "running", "pending") if k in counts}
    painter.ok(at(), f"verify(): ok={verify.get('ok')}  counts={shown}")

    ok = (
        bool(verify.get("ok"))
        and audit.get("effects") == 1
        and audit.get("duplicate_effects") == 0
        and audit.get("missing_effects") == 0
        and audit.get("ledger") == {"customer-42": 100}
        and counts.get("succeeded") == len(TASKS)
    )
    if svg_path is not None:
        svg_path.parent.mkdir(parents=True, exist_ok=True)
        render_svg(events, verify, svg_path, kill_ts)
        painter.info(at(), f"timeline written to {svg_path}")
    if not ok:
        painter.kill(at(), "DEMO FAILED - an invariant check did not pass")
        return 1
    painter.ok(
        at(),
        "DEMO OK - worker killed mid-task, lease reaped, all tasks succeeded,"
        " external effect applied exactly once",
    )
    return 0


# ---------------------------------------------------------------------- SVG


def _segments(
    task_events: list[dict], t_end: int, kill_ts: int | None, task_id: str
) -> tuple[list[tuple[int, int, str]], tuple[int, str] | None]:
    segs: list[tuple[int, int, str]] = []
    start: int | None = None
    kind: str | None = None
    finish: tuple[int, str] | None = None
    for ev in task_events:
        name, ts = ev["event"], ev["ts"]
        if name == "created":
            start, kind = ts, "pending"
        elif name == "claimed":
            if kind is not None and start is not None:
                segs.append((start, ts, kind))
            start, kind = ts, "running"
        elif name == "lease_expired_reclaimed":
            if kind is not None and start is not None:
                if kind == "running" and task_id == KILLED and kill_ts and start < kill_ts < ts:
                    segs.append((start, kill_ts, "running"))
                    segs.append((kill_ts, ts, "orphan"))
                elif kind == "running":
                    segs.append((start, ts, "orphan"))
                else:
                    segs.append((start, ts, kind))
            start, kind = ts, "pending"
        elif name in FINAL_EVENTS:
            if kind is not None and start is not None:
                segs.append((start, ts, kind))
                kind = None
            finish = (ts, name)
    if kind is not None and start is not None:
        segs.append((start, t_end, kind))
    return segs, finish


def render_svg(events: list[dict], verify: dict, path: Path, kill_ts: int) -> None:
    if not events:
        return
    t0 = min(e["ts"] for e in events)
    t_end = max(max(e["ts"] for e in events), kill_ts)
    span = max(1, t_end - t0)
    width, row_h, left, top = 960, 36, 132, 118
    chart_w = width - left - 40
    task_order = [t["id"] for t in TASKS]
    by_task = {tid: [e for e in events if e["task_id"] == tid] for tid in task_order}
    rows_h = row_h * len(task_order)
    footer_y = top + rows_h + 34
    height = footer_y + 92

    def x(ts: int) -> float:
        return left + (ts - t0) / span * chart_w

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}"'
        f' viewBox="0 0 {width} {height}"'
        ' font-family="ui-sans-serif, -apple-system, Segoe UI, Helvetica, Arial, sans-serif">',
        f'<rect width="{width}" height="{height}" rx="14" fill="#ffffff"/>',
        f'<rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="14"'
        ' fill="none" stroke="#e2e8f0"/>',
        '<text x="24" y="38" font-size="20" font-weight="700" fill="#0f172a">'
        "CrashFlow \u2014 hard crash, automatic recovery</text>",
        '<text x="24" y="60" font-size="12.5" fill="#475569">'
        "5-task DAG \u00b7 2 real worker processes \u00b7 worker-A killed mid-task \u00b7"
        " lease expires \u00b7 worker-B reaps and finishes the job</text>",
    ]
    legend = [
        ("pending", "pending"),
        ("running", "running"),
        ("orphan", "orphaned lease (dead owner)"),
        ("succeeded", "succeeded"),
    ]
    lx = 24.0
    for kind, label in legend:
        parts.append(
            f'<rect x="{lx:.1f}" y="76" width="14" height="12" rx="3"'
            f' fill="{PALETTE[kind]}"/>'
        )
        parts.append(
            f'<text x="{lx + 20:.1f}" y="86.5" font-size="11.5" fill="#334155">'
            f"{escape(label)}</text>"
        )
        lx += 34 + 6.3 * len(label)

    kx = x(kill_ts)
    parts.append(
        f'<line x1="{kx:.1f}" y1="{top - 10}" x2="{kx:.1f}" y2="{top + rows_h}"'
        ' stroke="#ef4444" stroke-width="1.6" stroke-dasharray="5 4"/>'
    )
    parts.append(
        f'<text x="{min(kx + 6, width - 150):.1f}" y="{top - 14}" font-size="11.5"'
        ' font-weight="700" fill="#dc2626">worker-A hard-killed</text>'
    )

    for i, tid in enumerate(task_order):
        cy = top + i * row_h + row_h / 2
        parts.append(
            f'<text x="{left - 12}" y="{cy + 4:.1f}" font-size="12.5"'
            ' font-family="ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"'
            f' fill="#0f172a" text-anchor="end">{escape(tid)}</text>'
        )
        parts.append(
            f'<line x1="{left}" y1="{cy:.1f}" x2="{width - 40}" y2="{cy:.1f}"'
            f' stroke="#f1f5f9" stroke-width="{row_h - 8}"/>'
        )
        segs, finish = _segments(by_task[tid], t_end, kill_ts, tid)
        for seg_start, seg_end, kind in segs:
            if seg_end <= seg_start:
                continue
            sx, ex = x(seg_start), x(seg_end)
            bar_w = max(2.0, ex - sx)
            if kind == "orphan":
                parts.append(
                    f'<rect x="{sx:.1f}" y="{cy - 9:.1f}" width="{bar_w:.1f}" height="18"'
                    f' rx="5" fill="{PALETTE[kind]}" stroke="#b45309" stroke-width="1"'
                    ' stroke-dasharray="4 3"/>'
                )
            else:
                parts.append(
                    f'<rect x="{sx:.1f}" y="{cy - 9:.1f}" width="{bar_w:.1f}" height="18"'
                    f' rx="5" fill="{PALETTE[kind]}"/>'
                )
        if finish is not None:
            fx = x(finish[0])
            color = "#16a34a" if finish[1] == "succeeded" else "#dc2626"
            mark = "\u2713" if finish[1] == "succeeded" else "\u2715"
            parts.append(f'<circle cx="{fx:.1f}" cy="{cy:.1f}" r="8" fill="{color}"/>')
            parts.append(
                f'<text x="{fx:.1f}" y="{cy + 4:.1f}" font-size="11" font-weight="700"'
                f' fill="#ffffff" text-anchor="middle">{mark}</text>'
            )
        if tid == KILLED:
            reclaimed = next(
                (e for e in by_task[tid] if e["event"] == "lease_expired_reclaimed"), None
            )
            if reclaimed is not None:
                rx = x(reclaimed["ts"])
                parts.append(
                    f'<polygon points="{rx:.1f},{cy - 16:.1f} {rx - 6:.1f},{cy - 25:.1f}'
                    f' {rx + 6:.1f},{cy - 25:.1f}" fill="#b45309"/>'
                )
                parts.append(
                    f'<text x="{min(rx + 8, width - 220):.1f}" y="{cy - 21:.1f}"'
                    ' font-size="11" font-weight="600" fill="#92400e">'
                    "lease expired \u2192 reaped</text>"
                )

    duration = f"{span / 1000:.1f} s from first event to last"
    parts.append(
        f'<text x="{width - 40}" y="{top + rows_h + 14}" font-size="11" fill="#64748b"'
        f' text-anchor="end">{escape(duration)}</text>'
    )
    parts.append(
        f'<line x1="24" y1="{footer_y}" x2="{width - 24}" y2="{footer_y}"'
        ' stroke="#e2e8f0"/>'
    )
    audit = verify.get("external_audit", {})
    lines = [
        f"verify(): ok={str(verify.get('ok')).lower()} \u00b7 task-store problems:"
        f" {len(verify.get('task_store_problems', []))}",
        f"external simulator: effects={audit.get('effects')} \u00b7"
        f" duplicate_effects={audit.get('duplicate_effects')} \u00b7"
        f" missing={audit.get('missing_effects')} \u00b7"
        f" ledger={json.dumps(audit.get('ledger'))}",
        "events(archive): created \u2192 claimed(worker-A) \u2192 lease_expired_reclaimed"
        " \u2192 claimed(worker-B) \u2192 succeeded",
    ]
    for j, line in enumerate(lines):
        parts.append(
            f'<text x="24" y="{footer_y + 24 + j * 18}" font-size="12"'
            ' font-family="ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"'
            f' fill="#334155">{escape(line)}</text>'
        )
    parts.append("</svg>")
    path.write_text("\n".join(parts) + "\n", encoding="utf-8")


# --------------------------------------------------------------------- entry


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--workdir", default=None, help="keep the demo database in this directory"
    )
    parser.add_argument("--svg", default=None, help="write the run timeline as an SVG file")
    parser.add_argument("--no-color", action="store_true")
    args = parser.parse_args(argv)
    painter = Painter(not args.no_color and sys.stdout.isatty())
    svg_path = Path(args.svg).resolve() if args.svg else None
    try:
        if args.workdir:
            workdir = Path(args.workdir).resolve()
            workdir.mkdir(parents=True, exist_ok=True)
            return run_demo(painter, workdir, svg_path)
        with tempfile.TemporaryDirectory(prefix="crashflow-demo-") as tmp:
            return run_demo(painter, Path(tmp), svg_path)
    except DemoError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
