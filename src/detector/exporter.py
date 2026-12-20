"""Client for jenkins-testops-exporter's GET /api/v1/tests."""
import json
import urllib.error
import urllib.parse
import urllib.request


class ExporterError(Exception):
    """The exporter could not be read."""


def fetch_tests(url, job="all", type_="", timeout=30.0):
    """Return the list of test verdicts served by the exporter."""
    query = {"history": "1", "limit": "10000"}
    if job and job != "all":
        query["job"] = job
    if type_:
        query["type"] = type_
    full = f"{url}/api/v1/tests?{urllib.parse.urlencode(query)}"
    req = urllib.request.Request(full, headers={"Accept": "application/json", "User-Agent": "jenkins-flaky-tests-detector"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            raise ExporterError(
                f"{url} answered 404 for /api/v1/tests. Either it is not jenkins-testops-exporter, it is older than "
                "v0.2.0 (the first version with verdicts), or tests.classification.enabled is false."
            ) from e
        raise ExporterError(f"{full} answered HTTP {e.code}") from e
    except (urllib.error.URLError, OSError) as e:
        raise ExporterError(f"cannot reach the exporter at {url}: {e}") from e
    try:
        data = json.loads(body)
        tests = data["tests"]
    except (ValueError, KeyError, TypeError) as e:
        raise ExporterError(f"{full} did not return the expected JSON ({{'tests': [...]}})") from e
    if not isinstance(tests, list):
        raise ExporterError("'tests' in the exporter response is not a list")
    return tests
