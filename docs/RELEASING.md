# Releasing

CrashFlow is published to PyPI through GitHub Actions **Trusted Publishing**:
the publish job mints a short-lived OIDC token, so no API token is stored in
the repository or in repository secrets. The workflow lives in
[`.github/workflows/publish.yml`](../.github/workflows/publish.yml).

## One-time setup (PyPI)

The distribution name `crashflow` was free on PyPI when checked on 2026-12-15.
Before the first upload, register a pending trusted publisher:

1. Sign in at <https://pypi.org> and open **Publishing → Add a new pending
   publisher**.
2. Fill in:

   | Field | Value |
   | --- | --- |
   | PyPI Project Name | `crashflow` |
   | Owner | `ruslanudintsev-ai` |
   | Repository name | `CrashFlow` |
   | Workflow name | `publish.yml` |
   | Environment name | `pypi` |

3. Save. No token is created; the workflow authenticates with OIDC.

Optionally create a protected environment `pypi` in the GitHub repository
settings (**Settings → Environments**) so each publish waits for approval.

## Cutting a release

1. Bump the version in `pyproject.toml` and `crashflow/__init__.py`
   (`__version__`), and add the `CHANGELOG.md` entry.
2. Run the checks: `python -m ruff check .` and `python -m pytest`.
3. Optionally build and smoke-test locally:

   ```bash
   python -m build --outdir dist
   python -m venv /tmp/cf-venv
   /tmp/cf-venv/bin/pip install dist/*.whl
   ```

4. Commit, tag `v<version>` (for example `v0.2.0-alpha`) and push both the
   branch and the tag.
5. Create a GitHub release for the tag. Publishing the release triggers
   `publish.yml`:
   - `build` builds the sdist and the wheel and fails unless the release tag
     equals `v<version>` from `pyproject.toml`;
   - `publish` uploads both files with `pypa/gh-action-pypi-publish` inside the
     `pypi` environment (`id-token: write`).

The workflow can also be dispatched manually (`workflow_dispatch`) — for
example when a release was published before `publish.yml` existed. A version
that is already on PyPI cannot be uploaded again; bump the version instead.

## Verifying an upload

`0.1.0a0` was published on 2026-12-15 through `publish.yml`
(`workflow_dispatch`): <https://pypi.org/project/crashflow/0.1.0a0/>.

`0.2.0a0` was published on 2026-12-15 through `publish.yml`, triggered by the
GitHub prerelease `v0.2.0-alpha`:
<https://pypi.org/project/crashflow/0.2.0a0/>.

`0.2.0a1` was published on 2026-12-15 through `publish.yml`, triggered by the
GitHub prerelease `v0.2.0-alpha.1`:
<https://pypi.org/project/crashflow/0.2.0a1/>.

```bash
python -m pip install --upgrade crashflow==<version>
crashflow --version
```

The CLI prints `crashflow <version>`, while the distribution metadata follows
PEP 440 and normalises pre-releases: `0.2.0-alpha.1` is published as
`0.2.0a1`, and `0.2.0-alpha.2` normalises to `0.2.0a2`.
