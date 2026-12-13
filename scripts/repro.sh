#!/usr/bin/env bash
# One-command reproduction: install, test, crash-test, chaos load test.
#
#   bash scripts/repro.sh              full run (10 000 tasks, 16 processes)
#   bash scripts/repro.sh --quick      smaller load test (500 tasks, 6 processes)
#   bash scripts/repro.sh --tests-only skip the load test
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

PYTHON="${PYTHON:-python}"
MODE="full"
for arg in "$@"; do
  case "$arg" in
    --quick) MODE="quick" ;;
    --tests-only) MODE="tests" ;;
    *) echo "unknown argument: $arg" >&2; exit 2 ;;
  esac
done

step() { printf '\n\033[1m==> %s\033[0m\n' "$1"; }

step "Environment"
"$PYTHON" --version
"$PYTHON" -c "import sqlite3; print('sqlite', sqlite3.sqlite_version)"

step "Installing CrashFlow (editable, no runtime dependencies)"
"$PYTHON" -m pip install --quiet --disable-pip-version-check -e . 2>/dev/null \
  || echo "pip install skipped; running from the repository root"

step "Unit and integration tests"
"$PYTHON" -m pytest -m "not slow and not crash" -q

step "Real-process crash recovery tests"
"$PYTHON" -m pytest tests/test_crash_recovery.py -q

if [ "$MODE" = "tests" ]; then
  step "Done (load test skipped)"
  exit 0
fi

step "In-suite chaos load test"
"$PYTHON" -m pytest tests/test_load.py -q

if [ "$MODE" = "quick" ]; then
  LOAD_ARGS=(--tasks 500 --procs 6 --timeout-s 900)
else
  LOAD_ARGS=(--tasks 10000 --procs 16 --timeout-s 3600)
fi

step "Chaos load test: ${LOAD_ARGS[*]}"
mkdir -p bench/out
"$PYTHON" -m bench.loadtest "${LOAD_ARGS[@]}" --report bench/out/report.json > bench/out/loadtest.log 2>&1 \
  || { echo "load test FAILED; tail of bench/out/loadtest.log:"; tail -60 bench/out/loadtest.log; exit 1; }

step "Load test report"
"$PYTHON" - <<'PY'
import json
from pathlib import Path

report = json.loads(Path("bench/out/report.json").read_text(encoding="utf-8"))
print(f"ok: {report['ok']}")
print(f"tasks: {report['tasks']}  counts: {report['counts']}")
print(f"chaos: {report['chaos']}")
print(f"external effects: {report['external']['effects']} "
      f"(expected {report['expected_external_effects']}), "
      f"duplicates: {report['external']['duplicate_effects']}")
print("checks:")
for name, value in sorted(report["checks"].items()):
    print(f"  {'PASS' if value else 'FAIL'}  {name}")
raise SystemExit(0 if report["ok"] else 1)
PY

step "All checks passed"
