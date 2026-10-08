# Tests

`tests/unit/` runs on every pull request and every push to `main` (`.github/workflows/test.yml`). These tests must run offline: no proxy, no network, no `PROXY_SOCKET_PATH`. Fake the gRPC layer instead.

```bash
pip install -e . pytest -e ../blockdb-py   # the Pipeline tests import blockdb-py
python -m pytest tests/unit -q
```

Tests that need a real proxy or production data are not run in CI. Put them under `tests/e2e/` as pytest tests that skip themselves when `PROXY_SOCKET_PATH` is unset, and run them by hand. One-off scripts (repros, probes, demos) stay out of the repository; the git-ignored `test/` directory is the place for them.
