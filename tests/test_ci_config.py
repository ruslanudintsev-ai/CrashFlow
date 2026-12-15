"""The workflow file is code: a job that runs pytest has to install pytest.

The first CI run failed for exactly this reason — the chaos job installed the
package without the ``dev`` extra — and nothing in the test suite could see it.
"""

from __future__ import annotations

import re
from pathlib import Path

WORKFLOW = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml"
PUBLISH_WORKFLOW = WORKFLOW.parent / "publish.yml"


def _jobs() -> dict[str, str]:
    body = WORKFLOW.read_text(encoding="utf-8").split("\njobs:\n", 1)[1]
    jobs: dict[str, str] = {}
    for part in re.split(r"^  (?=[A-Za-z0-9_-]+:$)", body, flags=re.MULTILINE):
        if not part.strip():
            continue
        jobs[part.split(":", 1)[0].strip()] = part
    return jobs


def test_the_workflow_defines_the_expected_jobs():
    assert set(_jobs()) == {"test", "load", "package"}


def test_every_job_that_runs_pytest_installs_the_dev_extra():
    for name, body in _jobs().items():
        if "pytest" in body:
            assert '".[dev]"' in body, f"job {name!r} runs pytest without the dev extra"


def test_the_load_job_uploads_the_report_it_writes():
    body = _jobs()["load"]
    written = re.search(r"--report\s+(\S+)", body)
    uploaded = re.search(r"path:\s*(\S+)", body)
    assert written is not None and uploaded is not None
    assert written.group(1) == uploaded.group(1)


def test_the_test_matrix_covers_three_operating_systems():
    body = _jobs()["test"]
    systems = re.search(r"os:\s*\[([^\]]+)\]", body)
    assert systems is not None
    assert {name.strip() for name in systems.group(1).split(",")} == {
        "ubuntu-latest",
        "windows-latest",
        "macos-latest",
    }


def test_the_package_job_smoke_tests_both_distributions():
    body = _jobs()["package"]
    assert "python -m build" in body
    assert "dist/*.whl" in body
    assert "dist/*.tar.gz" in body
    assert "crashflow verify" in body


def test_publish_workflow_uses_trusted_publishing_not_a_stored_token():
    body = PUBLISH_WORKFLOW.read_text(encoding="utf-8")
    assert "types: [published]" in body
    assert "pypa/gh-action-pypi-publish@release/v1" in body
    assert "id-token: write" in body
    assert "name: pypi" in body
    assert "contents: read" in body
    for forbidden in ("password:", "twine", "__token__", "PYPI_API_TOKEN"):
        assert forbidden not in body


def test_publish_workflow_checks_the_release_tag_against_the_packaged_version():
    body = PUBLISH_WORKFLOW.read_text(encoding="utf-8")
    assert "GITHUB_REF_NAME" in body
    assert "pyproject.toml" in body
