"""The live crash-recovery demo script really recovers and renders its timeline."""

from __future__ import annotations

import os
import subprocess
import sys

from tests.helpers import REPO_ROOT


def test_demo_recovers_from_a_hard_kill(tmp_path):
    svg = tmp_path / "demo.svg"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "demo.py"),
            "--no-color",
            "--workdir",
            str(tmp_path / "work"),
            "--svg",
            str(svg),
        ],
        env={**os.environ, "PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "hard-killed worker-A" in proc.stdout
    assert "lease_expired_reclaimed" in proc.stdout
    assert "DEMO OK" in proc.stdout
    text = svg.read_text(encoding="utf-8")
    assert text.startswith("<svg")
    assert "worker-A hard-killed" in text
    assert "lease expired" in text
