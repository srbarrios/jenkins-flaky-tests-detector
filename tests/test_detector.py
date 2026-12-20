import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import flaky_detector
from detector import config as cfgmod
from detector import llm
from detector.exporter import ExporterError, fetch_tests
from detector.pipeline import analyze


def t(name, pattern, score=0.9, history="PPFP", revisions=None, **kw):
    d = {"jenkins_job": "shop/e2e", "type": "e2e", "labels": {"environment": "qa"}, "class": "pkg.CartTest", "test": name,
         "pattern": pattern, "score": score, "reason_code": "x", "reason": f"rules say {pattern}",
         "stats": {"builds": len(history), "failures": history.count("F"), "transitions": 2, "same_revision_flips": 0, "fail_streak": 1},
         "history": history, "revisions": revisions or []}
    d.update(kw)
    return d


class FakeExporter:
    """Serves a fixed /api/v1/tests like jenkins-testops-exporter."""

    def __init__(self, tests, status=200):
        outer = self
        self.requests = []

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                outer.requests.append(self.path)
                if status != 200:
                    self.send_response(status)
                    self.end_headers()
                    return
                body = json.dumps({"count": len(tests), "tests": tests}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        self.srv = HTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.srv.server_port}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()


@pytest.fixture
def exporter():
    made = []

    def make(tests, status=200):
        e = FakeExporter(tests, status)
        made.append(e)
        return e

    yield make
    for e in made:
        e.close()


# --- pipeline -------------------------------------------------------------

def test_rule_verdicts_pass_through_without_calling_the_llm():
    calls = []
    rep, asked = analyze([t("a", "flaky", 0.95), t("b", "regression", 0.05)], judge=lambda x: calls.append(x), cache={})
    assert calls == [] and asked == 0
    assert [r["failure_pattern"] for r in rep] == ["FLAKY", "REGRESSION"]
    assert rep[0]["source"] == "rules" and rep[0]["reasoning"] == "rules say flaky"


def test_v1_schema_fields_are_kept():
    rep, _ = analyze([t("a", "flaky", 0.95)])
    for k in ("job_name", "test_suite", "test_case", "flakiness_score", "failure_pattern", "reasoning"):
        assert k in rep[0]
    assert rep[0]["job_name"] == "shop/e2e" and rep[0]["test_suite"] == "pkg.CartTest" and rep[0]["test_case"] == "a"


def test_only_ambiguous_tests_reach_the_llm():
    asked = []

    def judge(test):
        asked.append(test["test"])
        return {"pattern": "FLAKY", "score": 0.8, "reasoning": "looks flaky"}

    rep, n = analyze([t("a", "flaky", 0.95), t("b", "ambiguous", 0.5)], judge=judge, model="m", cache={})
    assert asked == ["b"] and n == 1
    b = next(r for r in rep if r["test_case"] == "b")
    assert b["failure_pattern"] == "FLAKY" and b["flakiness_score"] == 0.8 and b["source"] == "llm" and b["llm_model"] == "m"
    assert b["rule_pattern"] == "AMBIGUOUS"


def test_llm_failure_falls_back_to_the_rules():
    def judge(_):
        raise RuntimeError("quota")

    rep, _ = analyze([t("b", "ambiguous", 0.5)], judge=judge, cache={})
    assert rep[0]["failure_pattern"] == "AMBIGUOUS" and rep[0]["source"] == "rules-fallback" and rep[0]["flakiness_score"] == 0.5


def test_no_llm_keeps_ambiguous_as_rules():
    rep, n = analyze([t("b", "ambiguous", 0.5)], judge=None)
    assert n == 0 and rep[0]["source"] == "rules" and rep[0]["failure_pattern"] == "AMBIGUOUS"


def test_cache_avoids_asking_twice_and_changes_when_history_changes():
    calls = []

    def judge(test):
        calls.append(1)
        return {"pattern": "FIXED", "score": 0.1, "reasoning": "r"}

    cache = {}
    analyze([t("b", "ambiguous", history="PFPF")], judge=judge, cache=cache)
    rep, n = analyze([t("b", "ambiguous", history="PFPF")], judge=judge, cache=cache)
    assert len(calls) == 1 and n == 0 and rep[0]["source"] == "llm-cache"
    analyze([t("b", "ambiguous", history="PFPFF")], judge=judge, cache=cache)
    assert len(calls) == 2


def test_cap_on_llm_calls():
    calls = []

    def judge(test):
        calls.append(1)
        return {"pattern": "FLAKY", "score": 0.7, "reasoning": "r"}

    tests = [t(f"x{i}", "ambiguous", history="PF" * (i + 2)) for i in range(5)]
    rep, n = analyze(tests, judge=judge, cache={}, max_llm=2)
    assert n == 2 and len(calls) == 2
    assert sorted(r["source"] for r in rep).count("rules-fallback") == 3


# --- llm helpers ----------------------------------------------------------

def test_compact_history_marks_revision_changes():
    assert llm.compact_history("PPFFP", ["a", "a", "b", "b", "b"]) == "PP|FFP"
    assert llm.compact_history("PPF", []) == "PPF"


def test_prompt_contains_history_and_no_secrets():
    p = llm.build_prompt(t("a", "ambiguous", history="PF", revisions=["a", "b"]))
    assert "P|F" in p and "pkg.CartTest.a" in p


@pytest.mark.parametrize("text", ["", "nope", "[]", '{"pattern":"MAYBE","score":0.5,"reasoning":"x"}',
                                   '{"pattern":"FLAKY","score":1.5,"reasoning":"x"}', '{"pattern":"FLAKY","score":"a","reasoning":"x"}',
                                   '{"pattern":"FLAKY","score":0.5,"reasoning":""}'])
def test_invalid_llm_answers_are_rejected(text):
    with pytest.raises(ValueError):
        llm.parse_answer(text)


def test_valid_llm_answers_are_normalised():
    assert llm.parse_answer('```json\n{"pattern":"flaky","score":0.756,"reasoning":" ok "}\n```') == {"pattern": "FLAKY", "score": 0.76, "reasoning": "ok"}


def test_gemini_judge_calls_the_sdk_with_deterministic_settings():
    pytest.importorskip("google.genai")

    class Models:
        def generate_content(self, **kw):
            Models.kw = kw
            return type("R", (), {"text": '{"pattern":"ENVIRONMENTAL","score":0.2,"reasoning":"infra"}'})()

    client = type("C", (), {"models": Models()})()
    out = llm.GeminiJudge("k", "gemini-x", client=client)(t("a", "ambiguous"))
    assert out["pattern"] == "ENVIRONMENTAL"
    assert Models.kw["model"] == "gemini-x"
    assert Models.kw["config"].temperature == 0 and Models.kw["config"].response_mime_type == "application/json"


# --- exporter client ------------------------------------------------------

def test_fetch_tests_and_query(exporter):
    e = exporter([t("a", "flaky")])
    out = fetch_tests(e.url, job="shop/e2e", type_="e2e")
    assert len(out) == 1
    assert "job=shop%2Fe2e" in e.requests[0] and "type=e2e" in e.requests[0] and "history=1" in e.requests[0]


def test_fetch_all_jobs_sends_no_job_filter(exporter):
    e = exporter([])
    fetch_tests(e.url, job="all")
    assert "job=" not in e.requests[0]


def test_old_exporter_gives_a_helpful_error(exporter):
    e = exporter([], status=404)
    with pytest.raises(ExporterError, match="v0.2.0"):
        fetch_tests(e.url)


def test_unreachable_exporter():
    with pytest.raises(ExporterError, match="cannot reach"):
        fetch_tests("http://127.0.0.1:1", timeout=1)


# --- config ---------------------------------------------------------------

def test_v1_config_is_rejected_with_a_pointer_to_the_migration_guide():
    with pytest.raises(cfgmod.ConfigError) as e:
        cfgmod.parse({"prometheus": {"url": "http://p"}, "gemini": {"api_key": "k"}})
    assert "MIGRATION.md" in str(e.value) and "v1.0.0" in str(e.value)


def test_config_defaults_and_key_from_environment():
    c = cfgmod.parse({"exporter": {"url": "http://x:9118/"}, "gemini": {"api_key": "YOUR_API_KEY"}}, environ={"GEMINI_API_KEY": "envkey"})
    assert c.exporter.url == "http://x:9118" and c.gemini.api_key == "envkey" and c.gemini.enabled
    assert c.output.directory == "/data" and c.gemini.model == "gemini-2.5-flash"
    assert not cfgmod.parse({"exporter": {"url": "http://x"}}, environ={}).gemini.enabled


@pytest.mark.parametrize("raw", [{}, {"exporter": {}}, {"exporter": {"url": "x:9118"}}, "text",
                                  {"exporter": {"url": "http://x"}, "gemini": {"max_tests_per_run": -1}}])
def test_invalid_config(raw):
    with pytest.raises(cfgmod.ConfigError):
        cfgmod.parse(raw, environ={})


# --- end to end -----------------------------------------------------------

def write_cfg(tmp_path, url, key=""):
    p = tmp_path / "c.yaml"
    p.write_text(f"exporter:\n  url: {url}\ngemini:\n  api_key: '{key}'\noutput:\n  directory: {tmp_path}/out\n")
    return str(p)


def test_end_to_end_without_llm(tmp_path, exporter, monkeypatch):
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    e = exporter([t("a", "flaky", 0.95), t("b", "ambiguous", 0.5)])
    assert flaky_detector.main(["--config", write_cfg(tmp_path, e.url)]) == 0
    rep = json.loads((tmp_path / "out" / "flaky_tests.json").read_text())
    assert [r["test_case"] for r in rep] == ["a", "b"] and rep[1]["source"] == "rules"


def test_end_to_end_with_llm_mock(tmp_path, exporter, monkeypatch):
    class Fake:
        def __init__(self, *a, **k):
            pass

        def __call__(self, test):
            return {"pattern": "FLAKY", "score": 0.66, "reasoning": "mock"}

    monkeypatch.setattr(flaky_detector, "GeminiJudge", Fake)
    e = exporter([t("b", "ambiguous", 0.5)])
    assert flaky_detector.main(["--config", write_cfg(tmp_path, e.url, "key")]) == 0
    rep = json.loads((tmp_path / "out" / "flaky_tests.json").read_text())
    assert rep[0]["failure_pattern"] == "FLAKY" and rep[0]["source"] == "llm"
    assert (tmp_path / "out" / "llm_cache.json").exists()


def test_failed_run_keeps_previous_report(tmp_path, exporter):
    out = tmp_path / "out"
    out.mkdir()
    (out / "flaky_tests.json").write_text('["previous"]')
    assert flaky_detector.main(["--config", write_cfg(tmp_path, "http://127.0.0.1:1")]) == 1
    assert (out / "flaky_tests.json").read_text() == '["previous"]'


def test_v1_config_exits_2(tmp_path):
    p = tmp_path / "old.yaml"
    p.write_text("prometheus:\n  url: http://p\n")
    assert flaky_detector.main(["--config", str(p)]) == 2
