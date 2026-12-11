# Release process

Repository: https://github.com/dannymanu02/DataQual

Distribution: `dataqual-engine`. Import: `dataqual`.

## Every GitHub version

1. Work on a `codex/<change>` branch (or a contributor's topic branch).
2. Add behavior tests, update docs and `CHANGELOG.md`.
3. Update the single version in `src/dataqual/__init__.py`.
4. Run lint, formatting, tests, examples, build and Twine metadata checks.
5. Inspect the wheel and source distribution; install the wheel into an empty
   environment and test imports without optional dependencies.
6. Push changes, wait for CI, and merge the reviewed version.
7. For v0.2 onward, CI tags a successful push to main as `vX.Y.Z` after all Python
   matrix jobs pass. Existing tags are never moved. Only the tag job has repository
   write permission. Create a GitHub release from that tag using the matching
   changelog section. Include built distribution artifacts if useful.

```bash
git push origin main
# CI creates the version tag after tests pass; it does not upload to PyPI.
```

Never move an existing published tag or replace a published version. Fixes get a
new patch version. Use `0.2.0a1`-style pre-releases for experimental milestones.

## PyPI and TestPyPI

The package is prepared for its first public alpha publication as
`dataqual-engine==0.4.0`. The library/import name remains `DataQual` / `dataqual`.
The unrelated `dataqual` distribution already exists. On December 11, 2026,
`dataqual-engine` returned HTTP 404 on both indexes; that check does not reserve it.

The [publishing workflow](../.github/workflows/publish.yml) builds an existing
version tag, checks that it belongs to main and matches the package version,
runs tests, validates distribution metadata and tests a clean wheel installation.
A workflow-file push exercises this build but **never publishes**. Manual runs
from `main` publish to TestPyPI, download the wheel, compare it byte-for-byte with
the build, then exercise the core examples and optional SQL integration. Selecting
`publish_to_pypi` uploads the same build artifacts to PyPI only after those checks
pass, then verifies installation from PyPI. Code execution and builds happen in
jobs without publishing credentials; only upload jobs receive OIDC permission.

### One-time account setup

Sign in to your own accounts on both sites (TestPyPI is a separate service), then
add a pending GitHub publisher at:

- [TestPyPI publishing settings](https://test.pypi.org/manage/account/publishing/)
- [PyPI publishing settings](https://pypi.org/manage/account/publishing/)

Use these exact values:

| Field | TestPyPI | PyPI |
| --- | --- | --- |
| PyPI project name | `dataqual-engine` | `dataqual-engine` |
| Owner | `dannymanu02` | `dannymanu02` |
| Repository name | `DataQual` | `DataQual` |
| Workflow name | `publish.yml` | `publish.yml` |
| Environment name | `testpypi` | `pypi` |

The workflow name is the filename, not its displayed title. No password or API
token belongs in this repository or in chat. The pending publisher creates the
project when its first upload succeeds; it does not reserve the name beforehand.
If the name becomes unavailable, stop and choose a new distribution name before
publishing. If you already own the project, add the publisher in that project's
publishing settings instead.

GitHub creates the named environments when the jobs first reference them. You
can also create `testpypi` and `pypi` in
[repository environment settings](https://github.com/dannymanu02/DataQual/settings/environments)
to configure deployment branch restrictions and optional required reviewers.
The workflow itself accepts publishing runs only from `main`.

### Run a release

1. Open [Publish Python package](https://github.com/dannymanu02/DataQual/actions/workflows/publish.yml).
2. Select **Run workflow**, branch **main**, and tag **v0.4.0** (or the next tested tag).
3. Leave **Also publish to PyPI** unchecked for a TestPyPI-only rehearsal. Select it
   when both publishers are configured to run the full TestPyPI-to-PyPI sequence.
4. Check all enabled jobs. If an environment has required reviewers, approve its
   deployment in GitHub when ready.
5. After the PyPI verification job passes, verify the
   [project page](https://pypi.org/project/dataqual-engine/) and update the README
   to replace the unpublished notice with `python -m pip install dataqual-engine`.

TestPyPI retries skip existing filenames, but the downloaded wheel must match the
new build exactly before production can proceed. A mismatch stops the release;
do not replace existing package files. Use a new version if the code or build
inputs changed. PyPI uploads do not skip existing releases. If an upload succeeded
but a later verification failed, rerun only the failed verification job rather
than uploading that version again. Existing Git tags are never moved.

A TestPyPI failure leaves production untouched. An upload that has already
succeeded cannot be undone by a later verification failure; diagnose it and ship
a new version if a package correction is needed. Retain the workflow artifacts
and logs for the release.

Official reference:

- [Creating a pending publisher](https://docs.pypi.org/trusted-publishers/creating-a-project-through-oidc/)
- [Publishing with Trusted Publishers](https://docs.pypi.org/trusted-publishers/using-a-publisher/)
- [PyPA publishing action](https://github.com/pypa/gh-action-pypi-publish)

Never commit API tokens, database credentials, or real user datasets.
