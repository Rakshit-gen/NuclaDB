CI and the Python release use these hash-locked dependencies. Regenerate
them from the repository root with uv targeting Python 3.12.

```sh
uv pip compile clients/python/pyproject.toml .github/requirements/ci.in --generate-hashes --universal --python-version 3.12 --no-header --no-annotate -o .github/requirements/requirements-ci.txt
uv pip compile .github/requirements/release.in --generate-hashes --python-version 3.12 --no-header --no-annotate -o .github/requirements/requirements-release.txt
```
