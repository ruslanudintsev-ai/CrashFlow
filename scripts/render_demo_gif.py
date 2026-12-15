#!/usr/bin/env python3
"""Render docs/demo.gif by recording a real run of scripts/demo.py.

The demo subprocess runs for real (real kill, real lease expiry); its stdout
lines and the SQLite event log are captured with timestamps and replayed as an
animated terminal + live timeline. Requires Pillow (not a runtime dependency of
CrashFlow): ``python -m pip install pillow``.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

TASKS = ["extract", "transform", "charge", "notify", "archive"]
KILLED = "archive"
FINAL_STATES = {"succeeded", "failed", "cancelled", "blocked"}

# palette
BG = "#0b1220"
PANEL = "#0f172a"
PANEL_2 = "#0b1220"
BORDER = "#1e293b"
TRACK = "#172033"
TEXT = "#e2e8f0"
DIM = "#94a3b8"
MUTED = "#64748b"
BLUE = "#3b82f6"
SKY = "#7dd3fc"
AMBER = "#f59e0b"
AMBER_DARK = "#b45309"
RED = "#ef4444"
RED_LIGHT = "#f87171"
GREEN = "#22c55e"
GREEN_DARK = "#16a34a"
GREEN_LIGHT = "#4ade80"
SLATE = "#334155"
WHITE = "#ffffff"

W, H = 960, 620
FRAME_MS = 70
HOLD_MS = 2600


# ------------------------------------------------------------------ recording


def _read_events(db_path: Path) -> list[dict]:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute("SELECT * FROM events ORDER BY seq").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def record_demo(workdir: Path) -> dict:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + (
        os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
    )
    cmd = [
        sys.executable,
        str(REPO_ROOT / "scripts" / "demo.py"),
        "--no-color",
        "--workdir",
        str(workdir),
    ]
    wall_start = time.time()
    started = time.monotonic()
    proc = subprocess.Popen(
        cmd,
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
    )
    assert proc.stdout is not None
    lines: list[tuple[float, str]] = []
    for raw in proc.stdout:
        lines.append((time.monotonic() - started, raw.rstrip("\n")))
    err = proc.stderr.read() if proc.stderr else ""
    rc = proc.wait(timeout=180)
    if rc != 0:
        raise SystemExit(f"demo failed with exit code {rc}:\n{err}")

    raw_events = _read_events(workdir / "crashflow.db")
    if not raw_events:
        raise SystemExit("demo produced no events")
    event_t0_ms = min(e["ts"] for e in raw_events)
    offset = event_t0_ms / 1000.0 - wall_start
    timed_events = [
        (offset + (e["ts"] - event_t0_ms) / 1000.0, e) for e in raw_events
    ]

    def line_time(needle: str) -> float | None:
        for t, text in lines:
            if needle in text:
                return t
        return None

    def event_of(task_id: str, name: str, worker: str | None = None):
        for et, ev in timed_events:
            if (
                ev["task_id"] == task_id
                and ev["event"] == name
                and (worker is None or ev["worker_id"] == worker)
            ):
                return et, ev
        return None, None

    kill_t = line_time("hard-killed worker-A")
    if kill_t is None:
        raise SystemExit("could not find the kill line in the demo output")
    claimed_a_t, claimed_a = event_of(KILLED, "claimed", "worker-A")
    reclaim_t, reclaim = event_of(KILLED, "lease_expired_reclaimed")
    claimed_b_t, claimed_b = event_of(KILLED, "claimed", "worker-B")
    succeeded_b_t, _ = event_of(KILLED, "succeeded", "worker-B")
    charge_ok_t, _ = event_of("charge", "succeeded")
    if None in (
        claimed_a_t,
        reclaim_t,
        claimed_b_t,
        succeeded_b_t,
        charge_ok_t,
    ):
        raise SystemExit("demo event log is missing an expected transition")

    lease_end_t = None
    if claimed_a and claimed_a["detail"]:
        try:
            expires_at = json.loads(claimed_a["detail"]).get("expires_at")
            if expires_at:
                lease_end_t = offset + (expires_at - event_t0_ms) / 1000.0
        except ValueError:
            lease_end_t = None

    end_t = max(
        [t for t, _ in lines] + [et for et, _ in timed_events] + [kill_t]
    )
    return {
        "lines": lines,
        "events": timed_events,
        "kill_t": kill_t,
        "claimed_a_t": claimed_a_t,
        "token_a": claimed_a["fencing_token"] if claimed_a else None,
        "reclaim_t": reclaim_t,
        "claimed_b_t": claimed_b_t,
        "token_b": claimed_b["fencing_token"] if claimed_b else None,
        "succeeded_b_t": succeeded_b_t,
        "charge_ok_t": charge_ok_t,
        "lease_end_t": lease_end_t,
        "verify_t": line_time("verify(): ok="),
        "audit_t": line_time("external audit:"),
        "ok_t": line_time("DEMO OK"),
        "end_t": end_t,
    }


# ------------------------------------------------------------------- rendering


def _state_at(events: list[tuple[float, dict]], t_now: float) -> dict[str, str]:
    states: dict[str, str] = {}
    for et, ev in events:
        if et > t_now:
            continue
        tid = ev["task_id"]
        if not tid:
            continue
        name = ev["event"]
        if name == "created":
            states.setdefault(tid, "pending")
        elif name == "claimed":
            states[tid] = "running"
        elif name in ("lease_expired_reclaimed", "requeued"):
            states[tid] = "pending"
        elif name in FINAL_STATES:
            states[tid] = name
    return states


def _task_segments(
    task_events: list[tuple[float, dict]],
    kill_t: float | None,
    t_now: float,
) -> tuple[list[tuple[float, float, str]], tuple[float, str] | None]:
    segs: list[tuple[float, float, str]] = []
    start: float | None = None
    kind: str | None = None
    finish: tuple[float, str] | None = None
    for et, ev in task_events:
        name = ev["event"]
        if name == "created":
            start, kind = et, "pending"
        elif name == "claimed":
            if kind is not None and start is not None and et > start:
                segs.append((start, et, kind))
            start, kind = et, "running"
        elif name == "lease_expired_reclaimed":
            if kind is not None and start is not None and et > start:
                if kind == "running" and kill_t is not None and start < kill_t < et:
                    segs.append((start, kill_t, "running"))
                    segs.append((kill_t, et, "orphan"))
                else:
                    segs.append((start, et, "orphan" if kind == "running" else kind))
            start, kind = et, "pending"
        elif name in FINAL_STATES:
            if kind is not None and start is not None and et > start:
                segs.append((start, et, kind))
            kind = None
            finish = (et, name)
    if kind is not None and start is not None:
        segs.append((start, max(t_now, start), kind))
    visible = []
    for seg_start, seg_end, seg_kind in segs:
        if seg_start >= t_now:
            continue
        visible.append((seg_start, min(seg_end, t_now), seg_kind))
    return visible, finish


class Renderer:
    def __init__(self, data: dict) -> None:
        from PIL import Image, ImageDraw

        self.Image = Image
        self.ImageDraw = ImageDraw
        self.data = data
        self._mono = "C:/Windows/Fonts/consola.ttf"
        self._monob = "C:/Windows/Fonts/consolab.ttf"
        self._sans = "C:/Windows/Fonts/segoeui.ttf"
        self._sansb = "C:/Windows/Fonts/segoeuib.ttf"
        self._fonts: dict[tuple[str, int], object] = {}

        self.mono_11 = self._font("mono", 11)
        self.mono_10 = self._font("mono", 10)
        self.sans_b20 = self._font("sansb", 20)
        self.sans_11 = self._font("sans", 11)
        self.sans_b11 = self._font("sansb", 11)
        self.sans_b12 = self._font("sansb", 12)
        self.sans_10 = self._font("sans", 10)
        self.sans_b10 = self._font("sansb", 10)
        self.big = self._font("sansb", 22)

        # terminal wrapping
        pad = 14
        panel_w = 500
        measure = ImageDraw.Draw(Image.new("RGB", (10, 10)))
        char_w = max(1.0, measure.textlength("M", font=self.mono_11))
        self.wrap_chars = int((panel_w - 2 * pad) / char_w)
        self.visual_lines: list[tuple[float, str]] = []
        for t, text in data["lines"]:
            wrapped = textwrap.wrap(
                text,
                width=self.wrap_chars,
                subsequent_indent="  ",
                break_long_words=False,
                break_on_hyphens=False,
            ) or [""]
            for part in wrapped:
                self.visual_lines.append((t, part))
        self.term_top = 120
        self.term_line_h = min(16.0, 460.0 / max(1, len(self.visual_lines)))

        # timeline geometry
        self.tl_left, self.tl_right = 612, 920
        self.tl_row_y = 134
        self.tl_row_h = 28
        self.axis_end = max(et for et, _ in data["events"]) + 0.25
        self.by_task = {
            tid: [(et, ev) for et, ev in data["events"] if ev["task_id"] == tid]
            for tid in TASKS
        }
        self.base = self._static_base()

    def _font(self, kind: str, size: int):
        from PIL import ImageFont

        key = (kind, size)
        if key not in self._fonts:
            paths = {
                "mono": [self._mono, "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"],
                "monob": [
                    self._monob,
                    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf",
                ],
                "sans": [self._sans, "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"],
                "sansb": [self._sansb, "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"],
            }[kind]
            font = None
            for path in paths:
                if Path(path).exists():
                    font = ImageFont.truetype(path, size)
                    break
            if font is None:
                font = ImageFont.load_default(size=size)
            self._fonts[key] = font
        return self._fonts[key]

    # ------------------------------------------------------------ static base

    def _static_base(self):
        Image, ImageDraw = self.Image, self.ImageDraw
        img = Image.new("RGB", (W, H), BG)
        d = ImageDraw.Draw(img)

        d.text((24, 16), "CrashFlow", font=self.sans_b20, fill=WHITE)
        d.text((148, 22), "live crash-recovery demo", font=self.sans_11, fill=DIM)
        d.text(
            (W - 24, 24),
            "real worker processes  \u00b7  real hard kill  \u00b7  real SQLite WAL",
            font=self.sans_10,
            fill=MUTED,
            anchor="ra",
        )

        # terminal panel
        d.rounded_rectangle((20, 78, 520, 596), radius=12, fill=PANEL, outline=BORDER)
        for i, color in enumerate((RED, AMBER, GREEN)):
            d.ellipse((36 + i * 16, 88, 46 + i * 16, 98), fill=color)
        d.text(
            (88, 88),
            "crashflow demo \u2014 python scripts/demo.py",
            font=self.mono_10,
            fill=MUTED,
        )
        d.line((20, 108, 520, 108), fill=BORDER)

        # timeline panel
        d.rounded_rectangle((532, 78, 940, 322), radius=12, fill=PANEL, outline=BORDER)
        d.text((548, 90), "Execution timeline", font=self.sans_b12, fill=TEXT)
        d.text(
            (924, 92),
            "5 tasks \u00b7 2 workers",
            font=self.sans_10,
            fill=MUTED,
            anchor="ra",
        )
        for i, tid in enumerate(TASKS):
            cy = self.tl_row_y + i * self.tl_row_h + self.tl_row_h / 2
            d.text(
                (602, cy),
                tid,
                font=self.mono_11,
                fill=TEXT,
                anchor="rm",
            )
            d.rounded_rectangle(
                (self.tl_left, cy - 7, self.tl_right, cy + 7),
                radius=4,
                fill=TRACK,
            )
        axis_y = self.tl_row_y + len(TASKS) * self.tl_row_h + 6
        d.text((612, axis_y), "0 s", font=self.sans_10, fill=MUTED)
        d.text(
            (920, axis_y),
            f"{self.axis_end:.1f} s",
            font=self.sans_10,
            fill=MUTED,
            anchor="ra",
        )

        # live state panel
        d.rounded_rectangle((532, 334, 940, 596), radius=12, fill=PANEL, outline=BORDER)
        d.text((548, 346), "Live state", font=self.sans_b12, fill=TEXT)
        self.counter_boxes = [
            ("succeeded", GREEN, 548),
            ("running", BLUE, 646),
            ("pending", DIM, 744),
            ("failed", RED, 842),
        ]
        for _label, _color, x in self.counter_boxes:
            d.rounded_rectangle((x, 368, x + 90, 424), radius=8, fill=PANEL_2, outline=BORDER)
        d.text((548, 438), "External simulator (SQLite)", font=self.sans_b11, fill=TEXT)
        d.rounded_rectangle((548, 454, 924, 510), radius=8, fill=PANEL_2, outline=BORDER)
        d.text((548, 522), "verify()", font=self.sans_b11, fill=TEXT)
        d.rounded_rectangle((548, 538, 924, 584), radius=8, fill=PANEL_2, outline=BORDER)
        return img

    # --------------------------------------------------------------- dynamic

    def _x(self, t: float) -> float:
        clamped = max(0.0, min(t, self.axis_end))
        return self.tl_left + clamped / self.axis_end * (self.tl_right - self.tl_left)

    def render(self, t_now: float):
        ImageDraw = self.ImageDraw
        img = self.base.copy()
        d = ImageDraw.Draw(img)
        data = self.data

        # terminal lines revealed so far
        for i, (line_t, text) in enumerate(self.visual_lines):
            if line_t > t_now:
                break
            y = self.term_top + i * self.term_line_h
            color, bold, body = self._style(text)
            font = self._font("monob", 11) if bold else self.mono_11
            if text.startswith("["):
                close = text.find("] ")
                if close > 0:
                    prefix, body = text[: close + 1], text[close + 2 :]
                    d.text((34, y), prefix, font=self.mono_11, fill=MUTED)
                    x_off = 34 + 5 + self._text_w(prefix)
                    d.text((x_off, y), body, font=font, fill=color)
                    continue
            d.text((34, y), body, font=font, fill=color)

        # timeline
        d.line(
            (self.tl_left, self.tl_row_y - 2, self.tl_right, self.tl_row_y - 2),
            fill=BORDER,
        )
        kill_t = data["kill_t"]
        for i, tid in enumerate(TASKS):
            cy = self.tl_row_y + i * self.tl_row_h + self.tl_row_h / 2
            segs, finish = _task_segments(self.by_task[tid], kill_t, t_now)
            for seg_start, seg_end, kind in segs:
                sx, ex = self._x(seg_start), self._x(seg_end)
                if ex <= sx:
                    continue
                rect = (sx, cy - 7, ex, cy + 7)
                if kind == "pending":
                    d.rounded_rectangle(rect, radius=4, fill=SLATE)
                elif kind == "running":
                    d.rounded_rectangle(rect, radius=4, fill=BLUE)
                elif kind == "orphan":
                    d.rounded_rectangle(
                        rect, radius=4, fill=AMBER, outline=AMBER_DARK, width=1
                    )
                else:
                    d.rounded_rectangle(rect, radius=4, fill=GREEN)
            if finish is not None and finish[0] <= t_now:
                fx = self._x(finish[0])
                color = GREEN_DARK if finish[1] == "succeeded" else RED
                d.ellipse((fx - 6, cy - 6, fx + 6, cy + 6), fill=color)
                if finish[1] == "succeeded":
                    d.line(
                        [(fx - 2.6, cy + 0.2), (fx - 0.6, cy + 2.3), (fx + 3.0, cy - 2.4)],
                        fill=WHITE,
                        width=2,
                    )
                else:
                    d.line((fx - 2.5, cy - 2.5, fx + 2.5, cy + 2.5), fill=WHITE, width=2)
                    d.line((fx - 2.5, cy + 2.5, fx + 2.5, cy - 2.5), fill=WHITE, width=2)

        # kill line
        if t_now >= kill_t:
            kx = self._x(kill_t)
            flash = t_now - kill_t < 0.35
            y0, y1 = self.tl_row_y - 6, self.tl_row_y + len(TASKS) * self.tl_row_h - 2
            for seg_y in range(int(y0), int(y1), 9):
                d.line(
                    (kx, seg_y, kx, min(seg_y + 5, y1)),
                    fill=RED,
                    width=2 if flash else 1,
                )
            r = 6 if flash else 5
            d.ellipse((kx - r, y0 - r + 2, kx + r, y0 + r + 2), fill=RED)
            d.line(
                (kx - 2.4, y0 - 0.4, kx + 2.4, y0 + 4.4), fill=WHITE, width=2
            )
            d.line(
                (kx - 2.4, y0 + 4.4, kx + 2.4, y0 - 0.4), fill=WHITE, width=2
            )

        # annotation line under the timeline
        note_y = self.tl_row_y + len(TASKS) * self.tl_row_h + 24
        note, note_color = self._timeline_note(t_now)
        d.text((548, note_y), note, font=self.sans_b10, fill=note_color)

        # live counters
        states = _state_at(data["events"], t_now)
        counts = {"succeeded": 0, "running": 0, "pending": 0, "failed": 0}
        for state in states.values():
            counts[state] = counts.get(state, 0) + 1
        for label, color, x in self.counter_boxes:
            d.text((x + 14, 372), str(counts[label]), font=self.big, fill=color)
            d.text((x + 14, 402), label, font=self.sans_10, fill=DIM)

        # external simulator
        if t_now >= data["charge_ok_t"]:
            # Drawn by hand: Consolas has no U+2713 glyph, so the character renders as tofu.
            d.line([(563, 470), (567, 474), (575, 465)], fill=GREEN_LIGHT, width=2)
            d.text(
                (582, 466),
                "credit customer-42 +100 applied",
                font=self.mono_10,
                fill=GREEN_LIGHT,
            )
            d.text(
                (562, 486),
                "effects=1  duplicate_effects=0  ledger={customer-42: 100}",
                font=self.mono_10,
                fill=DIM,
            )
        else:
            d.text(
                (562, 476),
                "waiting for the chain to reach charge ...",
                font=self.mono_10,
                fill=MUTED,
            )

        # verify + final banner
        if data["verify_t"] is not None and t_now >= data["verify_t"]:
            d.rounded_rectangle(
                (548, 538, 924, 584), radius=8, fill="#052e16", outline=GREEN_DARK
            )
            d.line([(562, 550), (566, 554), (574, 545)], fill=GREEN_LIGHT, width=2)
            d.text(
                (582, 543),
                "verify(): ok=True \u00b7 task-store problems: 0",
                font=self.mono_10,
                fill=GREEN_LIGHT,
            )
            if data["ok_t"] is not None and t_now >= data["ok_t"]:
                d.text(
                    (562, 562),
                    "DEMO OK \u2014 0 lost tasks, 0 duplicate effects",
                    font=self.sans_b11,
                    fill=GREEN_LIGHT,
                )
                if t_now - data["ok_t"] < 0.5 and int((t_now - data["ok_t"]) / 0.12) % 2 == 0:
                    d.rounded_rectangle(
                        (532, 334, 940, 596), radius=12, outline=GREEN, width=2
                    )
            else:
                d.text(
                    (562, 562),
                    "finishing external audit ...",
                    font=self.mono_10,
                    fill=MUTED,
                )
        else:
            d.text(
                (562, 553),
                "not run yet \u2014 waiting for the run to finish",
                font=self.mono_10,
                fill=MUTED,
            )
        return img

    def _text_w(self, text: str) -> float:
        return self.mono_11.getlength(text)

    def _style(self, text: str) -> tuple[str, bool, str]:
        s = text.strip()
        b = s.split("] ", 1)[1] if s.startswith("[") and "] " in s else s
        start = b[:1]
        if "hard-killed" in b:
            return RED_LIGHT, True, text
        if "DEMO OK" in b:
            return GREEN_LIGHT, True, text
        if "lease expired" in b or "still 'running'" in b or "lease left" in b:
            return "#fbbf24", False, text
        if "verify(): ok=" in b or "external audit:" in b or "completed archive" in b:
            return GREEN_LIGHT, False, text
        if "started worker" in b or "exited 0" in b:
            return SKY, False, text
        if "event log" in b:
            return DIM, True, text
        if start == "+":
            return DIM, False, text
        return TEXT, False, text

    def _timeline_note(self, t_now: float) -> tuple[str, str]:
        data = self.data
        kill_t = data["kill_t"]
        if t_now < data["claimed_a_t"]:
            return "worker-A working through the chain ...", MUTED
        if t_now < kill_t:
            return (
                f"worker-A claimed {KILLED} \u00b7 token {data['token_a']} \u00b7 sleeping 4 s",
                SKY,
            )
        if t_now < data["reclaim_t"]:
            if data["lease_end_t"] is not None:
                remaining = max(0.0, data["lease_end_t"] - t_now)
                return (
                    f"worker-A hard-killed \u00b7 lease expires in {remaining:.1f} s",
                    RED_LIGHT,
                )
            return "worker-A hard-killed \u00b7 waiting for the lease to expire", RED_LIGHT
        if t_now < data["claimed_b_t"]:
            return "lease expired \u2192 worker-B reaped the orphaned task", AMBER
        if t_now < data["succeeded_b_t"]:
            return (
                f"worker-B claimed {KILLED} \u00b7 token {data['token_b']} \u00b7 re-running",
                SKY,
            )
        return "recovered: worker-B completed the task and the chain is intact", GREEN_LIGHT


# ---------------------------------------------------------------------- build


def build_gif(data: dict, gif_path: Path, preview_dir: Path | None = None) -> None:
    from PIL import Image

    renderer = Renderer(data)
    end_t = data["end_t"] + 0.5
    times: list[float] = []
    t = 0.0
    while t <= end_t:
        times.append(t)
        t += FRAME_MS / 1000.0
    times.append(end_t)

    rgb_frames: list = []
    for t_now in times:
        rgb_frames.append(renderer.render(t_now))

    # shared palette from a few representative frames
    samples = [rgb_frames[0], rgb_frames[len(rgb_frames) // 3], rgb_frames[-1]]
    sheet = Image.new("RGB", (W, H * len(samples)))
    for i, frame in enumerate(samples):
        sheet.paste(frame, (0, i * H))
    palette = sheet.quantize(colors=64, dither=Image.Dither.NONE)

    quantized = [
        frame.quantize(palette=palette, dither=Image.Dither.NONE) for frame in rgb_frames
    ]

    # merge consecutive identical frames into longer durations
    frames = [quantized[0]]
    durations = [FRAME_MS]
    for frame in quantized[1:]:
        if frame.tobytes() == frames[-1].tobytes():
            durations[-1] += FRAME_MS
        else:
            frames.append(frame)
            durations.append(FRAME_MS)
    durations[-1] += HOLD_MS

    if preview_dir is not None:
        preview_dir.mkdir(parents=True, exist_ok=True)
        for idx in sorted({0, len(rgb_frames) // 4, len(rgb_frames) // 2, len(rgb_frames) - 1}):
            rgb_frames[idx].save(preview_dir / f"frame_{idx:04d}.png")

    gif_path.parent.mkdir(parents=True, exist_ok=True)
    frames[0].save(
        gif_path,
        format="GIF",
        save_all=True,
        append_images=frames[1:],
        duration=durations,
        loop=0,
        optimize=True,
        disposal=1,
    )
    print(
        f"wrote {gif_path} ({gif_path.stat().st_size / 1024:.0f} KiB,"
        f" {len(frames)} frames, {sum(durations) / 1000:.1f} s, {W}x{H})"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gif", default=str(REPO_ROOT / "docs" / "demo.gif"))
    parser.add_argument("--preview-dir", default=None, help="save a few PNG frames for review")
    args = parser.parse_args(argv)
    try:
        import PIL  # noqa: F401
    except ImportError:
        print("error: Pillow is required: python -m pip install pillow", file=sys.stderr)
        return 1
    with tempfile.TemporaryDirectory(prefix="crashflow-gif-") as tmp:
        data = record_demo(Path(tmp))
    preview = Path(args.preview_dir) if args.preview_dir else None
    build_gif(data, Path(args.gif), preview)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
