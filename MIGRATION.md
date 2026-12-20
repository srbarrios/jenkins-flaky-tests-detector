# Migrating from v1 to v2

Version 2 is a **breaking change**. Read this page before you update anything that runs the detector.

## Do I have to migrate?

No. Nothing breaks until *you* change the image tag or the code you run.

| If you... | What happens |
|---|---|
| Run `ghcr.io/srbarrios/jenkins-flaky-tests-detector:v1.0.0` (or build from tag `v1.0.0` / branch `legacy/v1`) | Nothing changes. v1 keeps working with the old `jenkins-exporter` and Prometheus |
| Run `:latest` and re-pull | **You get v2 and it stops working** with the old configuration: it exits with an error that points here. Pin `:v1.0.0` to stay on v1 |
| Run `:main` | The `main` tag was renamed. Use `:edge` for unreleased code or a version tag |

v1 is not maintained any more. It is kept only so nobody is left without a working version.

## What changed and why

v1 read one sample per hour of `jenkins_build_test_case_failure_age` from Prometheus (metric of the old `jenkins-exporter`), guessed the missing samples, applied the rules and, in theory, asked Gemini about the unclear cases. In practice the Gemini client was created but never called.

v2 moves the rules into [`jenkins-testops-exporter`](https://github.com/srbarrios/jenkins-testops-exporter), which sees every build with its exact result and its **code revision**, and serves the verdicts at `GET /api/v1/tests`. The detector now:

1. reads those verdicts and keeps them (flaky, regression, fixed, environmental),
2. sends **only the `ambiguous` ones** to Gemini, with the history,
3. writes the same `flaky_tests.json` as before, so Grafana panels keep working.

## Requirements

| Before (v1) | Now (v2) |
|---|---|
| `uyuni-project/jenkins-exporter` metrics in Prometheus | `jenkins-testops-exporter` **v0.2.0 or later** |
| Prometheus reachable from the detector | The exporter reachable from the detector (default port 9118). Prometheus is not used by the detector |
| Gemini key required | Gemini key **optional** |

The exporter needs `tests.classification` enabled (it is by default) and, to remember histories across restarts, `collector.state_file`. See the exporter's [Test verdicts](https://github.com/srbarrios/jenkins-testops-exporter/blob/main/docs/classification.md).

## Configuration

| v1 | v2 |
|---|---|
| `prometheus.url` | `exporter.url` (the **exporter**, e.g. `http://jenkins-testops-exporter:9118`) |
| `prometheus.job_name` (`"all"` or a name) | `exporter.job` (`all` or the full Jenkins job name, e.g. `shop/e2e/nightly`) |
| `prometheus.lookback_days` | removed: the exporter's `tests.classification.window` (builds) decides |
| `prometheus.step_seconds` | removed |
| `gemini.api_key` | same, or the `GEMINI_API_KEY` environment variable. Optional |
| `gemini.model` | same |
| (none) | `gemini.max_tests_per_run`: maximum LLM calls per run, default 50 |
| `output.directory`, `output.filename` | same |

Job names change too: the old exporter used a `jobname` label; the new one uses the **full path** of the job (`folder/job/branch`) as `jenkins_job`.

Before:

```yaml
prometheus:
  url: "http://prometheus:9090"
  job_name: "all"
  lookback_days: 60
  step_seconds: 3600
gemini:
  api_key: "..."
  model: "gemini-2.5-flash"
output:
  directory: "/data"
  filename: "flaky_tests.json"
```

After:

```yaml
exporter:
  url: "http://jenkins-testops-exporter:9118"
  job: "all"
gemini:
  api_key: "..."          # optional
  model: "gemini-2.5-flash"
output:
  directory: "/data"
  filename: "flaky_tests.json"
```

## The output file

`flaky_tests.json` is still a list. The six v1 fields keep **name and meaning**:

`job_name`, `test_suite`, `test_case`, `flakiness_score`, `failure_pattern`, `reasoning`.

What is different in the values:

| | v1 | v2 |
|---|---|---|
| `failure_pattern` | `FLAKY`, `FIXED`, `REGRESSION`, `ENVIRONMENTAL`, `AMBIGUOUS`, `UNKNOWN` | the same, except `UNKNOWN` no longer exists: it is `AMBIGUOUS` |
| `flakiness_score` | rule constants (1.0, 0.95, 0.9, 0.05...) | exporter scores (1.0 and 0.95 for a flip on the same revision, 0.85 oscillation, 0.7 sporadic, 0.6 cluster, 0.05 regression), or the LLM's for ambiguous tests |
| `reasoning` | `OSCILLATION: Flipped state 3 times.` | a sentence from the exporter, or from the LLM |
| Which tests appear | every test that failed in the lookback window | every test the exporter tracks (it has failed within its window) |

New fields in every entry: `source` (`rules`, `llm`, `llm-cache` or `rules-fallback`), `test_type`, `labels`, `rule_pattern`, `rule_reason`, `history` and, for LLM answers, `llm_model`.

Verdicts will not match v1's one by one: the rules were improved when they moved (they use the code revision, and the unit is builds, not hours). The exporter's [differences table](https://github.com/srbarrios/jenkins-testops-exporter/blob/main/docs/classification.md#differences-from-the-original-detector-rules) lists them. Expect some tests to change verdict the first day.

Grafana panels: if they use `test_suite`, `test_case`, `flakiness_score`, `failure_pattern`, `reasoning` (the documented dashboard does), no change is needed. A filter on `failure_pattern == "UNKNOWN"` should use `"AMBIGUOUS"`.

## Docker

```bash
docker pull ghcr.io/srbarrios/jenkins-flaky-tests-detector:v2.0.1
```

Mounts, port 8080 and `CHECK_INTERVAL` are unchanged. Salt: only the config template changes (below).

## Step by step

1. Upgrade `jenkins-testops-exporter` to v0.2.0 or later and check `curl http://<exporter>:9118/api/v1/tests?limit=1`.
2. Write the new config next to the old one.
3. Run once with the new image and a different output directory, compare with the old report.
4. Switch the image and the config, restart.

## Rolling back

Use the v1 image and your old config:

```bash
docker run ... ghcr.io/srbarrios/jenkins-flaky-tests-detector:v1.0.0
```

or `git checkout legacy/v1`.
