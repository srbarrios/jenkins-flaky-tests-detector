# Changelog

## 2.0.1

Fixed
- The container image is now published for `linux/amd64` **and** `linux/arm64` (Apple Silicon, Graviton). `2.0.0` was amd64 only, so `docker pull` failed on arm64 machines with "no matching manifest". The code is the same as 2.0.0. The `v1.0.0` image stays amd64 only.

## 2.0.0

**BREAKING CHANGE.** Version 2 reads [`jenkins-testops-exporter`](https://github.com/srbarrios/jenkins-testops-exporter) (v0.2.0 or later) instead of Prometheus. It does not work with the old `jenkins-exporter` metrics, and the `prometheus:` section of the configuration is gone. See [MIGRATION.md](MIGRATION.md). Version 1 stays available (`v1.0.0` tag, `ghcr.io/srbarrios/jenkins-flaky-tests-detector:v1.0.0`, branch `legacy/v1`).

Changed
- The rules that decide flaky, regression, fixed and environmental now live in the exporter, which has the exact build history and the code revisions. The detector keeps its verdicts.
- Gemini is now really used, and only for tests the exporter calls ambiguous. Before, the client was created but never called, and ambiguous tests were reported as `UNKNOWN`.
- Ambiguous tests are `AMBIGUOUS` (not `UNKNOWN`) when no LLM answer is available.
- Pattern names, scores and the thresholds of the old rules changed with the move (see the exporter's `docs/classification.md`).
- The Docker image tag `latest` moves only when a version is released; pushes to `main` publish `edge`.

Added
- `exporter:` configuration, `gemini.max_tests_per_run` (cost guard), `GEMINI_API_KEY` environment variable.
- New fields in each result of `flaky_tests.json`: `source`, `test_type`, `labels`, `rule_pattern`, `rule_reason`, `history` (and `llm_model` when the LLM answered). The six v1 fields keep their names and meaning, so Grafana panels keep working.
- Answers of the LLM are validated, and cached so an unchanged history is never asked twice.
- A failed run never overwrites the previous report. A v1 configuration stops with an explanation.
- Tests (pytest) and a CI workflow.

Removed
- `prometheus-api-client` and `pandas` dependencies, the `prometheus:` configuration.

## 1.0.0

The version that existed before this changelog: harvests `jenkins_build_test_case_failure_age` from Prometheus and applies fixed rules.
