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

## PyPI — after the first usability review

This repository intentionally has no automatic upload on tag or release. GitHub
versioning can begin before the package is ready for a public package index.

1. Confirm the distribution name and PyPI account ownership. A name availability
   check is not a reservation. The `dataqual` name is already owned by another
   project. Keep the distribution metadata consistent with the approved name.
2. Configure a pending/trusted publisher for `dannymanu02/DataQual` on TestPyPI
   first and then PyPI, with a dedicated publishing workflow and environment.
3. Add a release workflow that tests/builds before upload, uses OIDC with
   `id-token: write` only in the publish job, and uses `pypa/gh-action-pypi-publish`.
   Configure GitHub environment reviewers for public package releases.
4. Test installation from TestPyPI in a fresh virtual environment, including
   metadata, imports, examples and optional SQL installation.
5. Publish the reviewed version to PyPI, verify its project page and install the
   exact version from PyPI. Update the README with the public install command.

Consult the current official instructions when configuring publishing:

- [Python packaging tutorial](https://packaging.python.org/en/latest/tutorials/packaging-projects/)
- [PyPI Trusted Publishers](https://docs.pypi.org/trusted-publishers/)
- [Publishing with GitHub Actions](https://packaging.python.org/en/latest/guides/publishing-package-distribution-releases-using-github-actions-ci-cd-workflows/)

Never commit API tokens, database credentials, or real user datasets.
