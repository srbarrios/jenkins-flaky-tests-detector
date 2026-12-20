"""Entry point: python3 flaky_detector.py --config config.yaml [--once]."""
import argparse
import logging
import os
import sys

from detector import __version__
from detector.config import ConfigError, load
from detector.exporter import ExporterError, fetch_tests
from detector.llm import GeminiJudge
from detector.pipeline import analyze, load_cache, save_json

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("flaky_detector")


def run_once(cfg):
    tests = fetch_tests(cfg.exporter.url, cfg.exporter.job, cfg.exporter.type, cfg.exporter.timeout_seconds)
    os.makedirs(cfg.output.directory, exist_ok=True)
    judge = None
    if cfg.gemini.enabled and cfg.gemini.max_tests_per_run > 0:
        judge = GeminiJudge(cfg.gemini.api_key, cfg.gemini.model, cfg.gemini.timeout_seconds)
    elif not cfg.gemini.enabled:
        logger.info("No Gemini API key: ambiguous tests keep the exporter's verdict")
    cache_path = os.path.join(cfg.output.directory, "llm_cache.json")
    cache = load_cache(cache_path)
    report, asked = analyze(tests, judge, cfg.gemini.model, cache, cfg.gemini.max_tests_per_run)
    out = os.path.join(cfg.output.directory, cfg.output.filename)
    save_json(out, report)  # written last and atomically: a failed run never leaves a half file
    if asked:
        save_json(cache_path, cache)
    logger.info("Done: %d tests, %d asked to the LLM, written to %s", len(report), asked, out)


def main(argv=None):
    p = argparse.ArgumentParser(description="Judge flaky Jenkins tests from jenkins-testops-exporter verdicts")
    p.add_argument("--config", default="/app/config.yaml")
    p.add_argument("--version", action="version", version=__version__)
    args = p.parse_args(argv)
    try:
        cfg = load(args.config)
    except ConfigError as e:
        logger.error("Configuration error: %s", e)
        return 2
    try:
        run_once(cfg)
    except ExporterError as e:
        logger.error("%s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
