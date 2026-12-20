"""One detection run: exporter verdicts in, report out."""
import hashlib
import json
import logging
import os

logger = logging.getLogger(__name__)


def _record(test, pattern, score, reasoning, source, **extra):
    """One entry of flaky_tests.json. The first six keys are the v1 schema: do not rename them."""
    rec = {
        "job_name": test.get("jenkins_job", ""),
        "test_suite": test.get("class", ""),
        "test_case": test.get("test", ""),
        "flakiness_score": score,
        "failure_pattern": pattern,
        "reasoning": reasoning,
        # new in v2
        "source": source,
        "test_type": test.get("type", ""),
        "labels": test.get("labels") or {},
        "rule_pattern": str(test.get("pattern", "")).upper(),
        "rule_reason": test.get("reason_code", ""),
        "history": test.get("history", ""),
    }
    rec.update(extra)
    return rec


def _key(test):
    raw = "\x1f".join([test.get("jenkins_job", ""), test.get("class", ""), test.get("test", ""),
                       test.get("history", ""), ",".join(test.get("revisions") or [])])
    return hashlib.sha256(raw.encode()).hexdigest()


def load_cache(path):
    try:
        with open(path) as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_json(path, data):
    tmp = f"{path}.tmp"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def analyze(tests, judge=None, model="", cache=None, max_llm=50):
    """Build the report. `judge` is None when the LLM is off; `cache` is mutated."""
    cache = {} if cache is None else cache
    report, asked, ambiguous_left = [], 0, 0
    for t in tests:
        rules_pattern = str(t.get("pattern", "")).upper()
        score = float(t.get("score", 0))
        reasoning = t.get("reason", "")
        if rules_pattern != "AMBIGUOUS":
            report.append(_record(t, rules_pattern, score, reasoning, "rules"))
            continue
        key = _key(t)
        verdict = cache.get(key)
        source = "llm-cache"
        if verdict is None and judge is not None and asked < max_llm:
            asked += 1
            try:
                verdict = judge(t)
                cache[key] = verdict
                source = "llm"
            except Exception as e:  # network, quota, invalid answer...
                logger.warning("LLM failed for %s.%s (%s); keeping the rules' verdict", t.get("class"), t.get("test"), e)
                verdict = None
        if verdict:
            report.append(_record(t, verdict["pattern"], verdict["score"], verdict["reasoning"], source, llm_model=model))
        else:
            if judge is not None and asked >= max_llm:
                ambiguous_left += 1
            report.append(_record(t, "AMBIGUOUS", score, reasoning, "rules-fallback" if judge is not None else "rules"))
    if ambiguous_left:
        logger.warning("%d ambiguous tests were not sent to the LLM (gemini.max_tests_per_run=%d)", ambiguous_left, max_llm)
    report.sort(key=lambda r: (-r["flakiness_score"], r["job_name"], r["test_suite"], r["test_case"]))
    return report, asked
