# AI-assisted Flaky Test Detector

> ## ⚠️ BREAKING CHANGE in v2: it now needs `jenkins-testops-exporter`
>
> **Version 2 does not work with the old `jenkins-exporter` / Prometheus setup.** It reads the verdicts served by [`jenkins-testops-exporter`](https://github.com/srbarrios/jenkins-testops-exporter) **v0.2.0 or later**, and its configuration changed (`prometheus:` became `exporter:`).
>
> - **Running v1 and happy with it?** Do nothing. Pin `ghcr.io/srbarrios/jenkins-flaky-tests-detector:v1.0.0` (or the tag `v1.0.0` / branch `legacy/v1`). **Do not re-pull `:latest`**: it is v2 now and it will stop with an error that points to the migration guide.
> - **Want v2?** Follow [MIGRATION.md](MIGRATION.md). The output file `flaky_tests.json` keeps its six fields, so Grafana panels keep working.
> - What changed and why: [CHANGELOG.md](CHANGELOG.md).

<img width="1024" height="559" alt="image" src="https://github.com/user-attachments/assets/351363d2-f7db-42bd-ba63-1aa4c44b2414" />

## Overview

`jenkins-testops-exporter` already tells you, for every failing test, whether it looks **flaky, a regression, fixed or environmental**, with a score and an explanation, using exact build history and code revisions. Most cases are clear and need nothing else.

Some are not: a test that just started failing, or one with a mixed past. The exporter calls those **`ambiguous`**. This detector:

1. **Reads** every verdict from the exporter (`GET /api/v1/tests`).
2. **Keeps** the clear ones as they are (source `rules`).
3. **Asks Gemini only about the `ambiguous` ones**, giving it the pass/fail history with the points where the code changed. The answer must be valid JSON with a known pattern, a score from 0 to 1 and a short reason; anything else is discarded.
4. **Writes** `flaky_tests.json` and serves it over HTTP for Grafana (Infinity data source).

If there is no API key, or the LLM fails, nothing breaks: the ambiguous tests keep the exporter's verdict (`source: rules-fallback`). If the exporter cannot be reached, the previous report is left untouched.

What the LLM can and cannot do here: it sees the history of one test, not your code or your logs. It helps to separate "unlucky three failures in a row" from "dead since the last release" in borderline histories, but it is an opinion. Every entry says where its verdict came from (`source`, `rule_pattern`), so you can tell.

Cost: a call only happens for an ambiguous test whose history changed since the last time (answers are cached in `llm_cache.json`), at most `gemini.max_tests_per_run` (50) per run.

## Architecture

```mermaid
graph TD
    A[Jenkins CI] -->|Builds, JUnit reports| B(jenkins-testops-exporter)
    B -->|Rules: flaky, regression, fixed, environmental, ambiguous| B
    B -->|GET /api/v1/tests| D[flaky-detector]
    D -->|Only ambiguous tests| E[Gemini]
    E -->|JSON verdict, validated| D
    D -->|Writes| F[flaky_tests.json]
    F -->|Served via HTTP| G[Grafana Infinity DS]
```

## Repository Structure

```text
.
├── Dockerfile
├── entrypoint.sh           # Web server + detection loop
├── requirements.txt
├── MIGRATION.md            # v1 -> v2
├── CHANGELOG.md
├── config/config.yaml.template
├── src/
│   ├── flaky_detector.py   # Entry point
│   ├── serve_results.py    # Sidecar HTTP server for Grafana
│   └── detector/           # config, exporter client, Gemini judge, pipeline
└── tests/                  # pytest (fake exporter server, mocked LLM)
```

## Configuration

When running in Docker the file is expected at `/app/config.yaml`.

```yaml
exporter:
  url: "http://jenkins-testops-exporter:9118"   # required
  job: "all"                # or one exact job name
  # type: ""                # only unit / integration / e2e ...
  # timeout_seconds: 30

gemini:                     # the whole section is optional
  api_key: "YOUR_API_KEY"   # or env GEMINI_API_KEY / GOOGLE_API_KEY
  model: "gemini-2.5-flash"
  max_tests_per_run: 50     # 0 turns the LLM off

output:
  directory: "/data"
  filename: "flaky_tests.json"
```

Requirements on the exporter: **v0.2.0 or later**, `tests.classification` enabled (default), and `collector.state_file` set so histories survive restarts.

## The output

A list; the first six fields are the same as in v1.

```json
{
  "job_name": "shop/e2e/nightly",
  "test_suite": "e2e.web.SearchTest",
  "test_case": "testSearch03",
  "flakiness_score": 0.95,
  "failure_pattern": "FLAKY",
  "reasoning": "Flipped between pass and fail 1 time(s) on the same code revision.",
  "source": "rules",
  "test_type": "e2e",
  "labels": {"environment": "qa", "version": "5.2.0-rc1"},
  "rule_pattern": "FLAKY",
  "rule_reason": "same_revision_flip",
  "history": "PPPPPPPPPFPFP"
}
```

`failure_pattern` is `FLAKY`, `REGRESSION`, `FIXED`, `ENVIRONMENTAL` or `AMBIGUOUS`. `source` is `rules` (exporter verdict), `llm` (Gemini answered now, `llm_model` is added), `llm-cache` (Gemini answered earlier for the same history) or `rules-fallback` (it was ambiguous and the LLM was off, failed or over the cap).

## Running locally (Docker)

```bash
docker build -t flaky-detector .
docker run -d --name flaky-detector -p 8080:8080 \
  -v $(pwd)/config.yaml:/app/config.yaml:ro \
  -v $(pwd)/data:/data \
  -e CHECK_INTERVAL=3600 \
  flaky-detector
```

  * **CHECK\_INTERVAL**: seconds between runs (default 14400, 4 hours).
  * **Port 8080**: serves `flaky_tests.json`.

## Running locally (Python)

```bash
pip install -r requirements.txt
python3 src/flaky_detector.py --config config.yaml   # one run
python3 src/serve_results.py --dir ./data            # the web server
```

Tests: `pip install -r requirements-dev.txt && python -m pytest`.

## Deployment (Salt states)

Only the config template changed with v2. The container state is the same as before, with the image pinned to a version.

  * **Registry:** `ghcr.io/srbarrios/jenkins-flaky-tests-detector` (pin a tag, e.g. `:v2.0.1`)
  * **Salt state:** `monitoring.jenkins_flaky_tests_detector`
  * **Pillar:** the API key (optional) is managed in the Salt Pillar.

`/srv/salt/monitoring/jenkins_flaky_tests_detector/jenkins_flaky_tests_detector_config.yaml.j2`:
```YAML
exporter:
  url: "{{ exporter_url }}"
  job: "{{ job_name }}"

gemini:
  api_key: "{{ api_key }}"
  model: "gemini-2.5-flash"

output:
  directory: "{{ output_dir }}"
  filename: "flaky_tests.json"
```

In the state, replace `prom_url` with `exporter_url: {{ pillar['flaky_tests_detection']['exporter_url'] }}`, set `image: ghcr.io/srbarrios/jenkins-flaky-tests-detector:v2.0.1` and keep the binds, port and `CHECK_INTERVAL`. In the Pillar, `prometheus_url` becomes `exporter_url`. Stay on v1 with the image `:v1.0.0` and the old template (see [MIGRATION.md](MIGRATION.md)).

## Grafana Integration

To visualize the data, create a new panel using the **Infinity Data Source**.

1.  **URL**: `http://<container_host_ip>:8080/flaky_tests.json`
2.  **Parser**: Backend
3.  **UQL Query**:
    ```text
    parse-json
    | project "job_name", "test_suite", "test_case", "flakiness_score", "failure_pattern", "reasoning", "source"
    | filter "flakiness_score" > 0.5
    | order by "flakiness_score" desc
    ```

Grafana Dashboard example:
```JSON
{
  "annotations": {
    "list": [
      {
        "builtIn": 1,
        "datasource": {
          "type": "datasource",
          "uid": "grafana"
        },
        "enable": true,
        "hide": true,
        "iconColor": "rgba(0, 211, 255, 1)",
        "name": "Annotations & Alerts",
        "type": "dashboard"
      }
    ]
  },
  "editable": true,
  "fiscalYearStartMonth": 0,
  "graphTooltip": 0,
  "id": 114,
  "links": [],
  "panels": [
    {
      "datasource": "FlakyTests",
      "fieldConfig": {
        "defaults": {
          "color": {
            "mode": "thresholds"
          },
          "custom": {
            "align": "left",
            "cellOptions": {
              "type": "auto"
            },
            "filterable": true,
            "inspect": false
          },
          "mappings": [
            {
              "options": {
                "ENVIRONMENTAL": {
                  "color": "blue",
                  "index": 2,
                  "text": "INFRA"
                },
                "FIXED": {
                  "color": "purple",
                  "index": 3,
                  "text": "FIXED"
                },
                "FLAKY": {
                  "color": "yellow",
                  "index": 0,
                  "text": "FLAKY"
                },
                "REGRESSION": {
                  "color": "red",
                  "index": 1,
                  "text": "REGRESSION"
                }
              },
              "type": "value"
            }
          ],
          "thresholds": {
            "mode": "absolute",
            "steps": [
              {
                "color": "green"
              },
              {
                "color": "#EAB839",
                "value": 0.5
              },
              {
                "color": "red",
                "value": 0.8
              }
            ]
          }
        },
        "overrides": [
          {
            "matcher": {
              "id": "byName",
              "options": "failure_pattern"
            },
            "properties": [
              {
                "id": "custom.cellOptions",
                "value": {
                  "type": "color-text",
                  "wrapText": false
                }
              },
              {
                "id": "custom.width",
                "value": 100
              },
              {
                "id": "displayName",
                "value": "Type"
              }
            ]
          },
          {
            "matcher": {
              "id": "byName",
              "options": "flakiness_score"
            },
            "properties": [
              {
                "id": "custom.cellOptions",
                "value": {
                  "mode": "lcd",
                  "type": "gauge",
                  "valueDisplayMode": "color"
                }
              },
              {
                "id": "min",
                "value": 0
              },
              {
                "id": "max",
                "value": 1
              },
              {
                "id": "custom.width",
                "value": 150
              },
              {
                "id": "displayName",
                "value": "Confidence"
              }
            ]
          }
        ]
      },
      "gridPos": {
        "h": 20,
        "w": 24,
        "x": 0,
        "y": 0
      },
      "id": 2,
      "options": {
        "cellHeight": "sm",
        "footer": {
          "countRows": false,
          "enablePagination": false,
          "fields": "",
          "reducer": [
            "sum"
          ],
          "show": false
        },
        "showHeader": true,
        "sortBy": []
      },
      "pluginVersion": "11.6.7",
      "targets": [
        {
          "columns": [],
          "datasource": "FlakyTests",
          "filters": [],
          "format": "table",
          "global_query_id": "",
          "parser": "backend",
          "refId": "A",
          "root_selector": "",
          "source": "url",
          "type": "json",
          "uql": "parse-json\n| filter \"job_name\" == \"${jobname}\"\n| project \"test_suite\", \"test_case\", \"failure_pattern\", \"flakiness_score\", \"reasoning\"\n| order by \"flakiness_score\" desc",
          "url": "http://localhost:9184/flaky_tests.json",
          "url_options": {
            "data": "",
            "method": "GET"
          }
        }
      ],
      "title": "AI Flaky Test Analysis for $jobname",
      "transformations": [],
      "type": "table"
    }
  ],
  "preload": false,
  "refresh": "1m",
  "schemaVersion": 41,
  "tags": [
    "ci",
    "quality"
  ],
  "templating": {
    "list": [
      {
        "current": {},
        "datasource": "FlakyTests",
        "definition": "parse-json | project \"job_name\" | distinct \"job_name\"",
        "hide": 0,
        "includeAll": false,
        "label": "Testsuite",
        "multi": false,
        "name": "jobname",
        "options": [],
        "query": "parse-json | project \"job_name\" | distinct \"job_name\"",
        "queryType": "uql",
        "refresh": 1,
        "regex": "",
        "skipUrlSync": false,
        "sort": 1,
        "type": "query"
      }
    ]
  },
  "time": {
    "from": "now-6h",
    "to": "now"
  },
  "timepicker": {},
  "timezone": "",
  "title": "Flaky Tests Detection",
  "uid": "flaky-tests",
  "version": 2
}
```

### Recommended Overrides

  * **flakiness\_score**: Set unit to `Percent (0-1.0)`.
  * **Thresholds**: Green (\< 20%), Red (\> 80%).

## Troubleshooting

**Logs:** `docker logs -f flaky-detector`

**Common errors:**

  * `This is a v1 configuration`: the config still has a `prometheus:` section. See [MIGRATION.md](MIGRATION.md).
  * `answered 404 for /api/v1/tests`: that URL is not `jenkins-testops-exporter`, it is older than v0.2.0, or `tests.classification.enabled` is false.
  * `cannot reach the exporter`: check `exporter.url` and the network between both containers. The previous report is kept.
  * `LLM failed for ...`: check the key, the model name and your quota. Those tests keep the exporter's verdict.
  * Empty list: the exporter only reports tests that have failed. A healthy suite gives `[]`.
  * `Connection Refused` on port 8080: map the container port.
