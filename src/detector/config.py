"""Configuration loading and validation."""
import os
from dataclasses import dataclass, field

import yaml

MIGRATION_URL = "https://github.com/srbarrios/jenkins-flaky-tests-detector/blob/main/MIGRATION.md"


class ConfigError(Exception):
    """The configuration file cannot be used."""


@dataclass
class ExporterConfig:
    url: str
    timeout_seconds: float = 30.0
    job: str = "all"          # "all" or one exact Jenkins job name
    type: str = ""            # optional: only this test type (unit, e2e...)


@dataclass
class GeminiConfig:
    api_key: str = ""
    model: str = "gemini-2.5-flash"
    max_tests_per_run: int = 50   # hard cap on LLM calls per run (cost guard)
    timeout_seconds: float = 60.0

    @property
    def enabled(self) -> bool:
        return bool(self.api_key)


@dataclass
class OutputConfig:
    directory: str = "/data"
    filename: str = "flaky_tests.json"


@dataclass
class Config:
    exporter: ExporterConfig
    gemini: GeminiConfig = field(default_factory=GeminiConfig)
    output: OutputConfig = field(default_factory=OutputConfig)


def _placeholder(value: str) -> bool:
    return value in ("", "YOUR_API_KEY", "YOUR_GOOGLE_API_KEY") or value.startswith("${")


def load(path: str, environ=None) -> Config:
    environ = os.environ if environ is None else environ
    try:
        with open(path) as f:
            raw = yaml.safe_load(f) or {}
    except OSError as e:
        raise ConfigError(f"cannot read {path}: {e}") from e
    except yaml.YAMLError as e:
        raise ConfigError(f"{path} is not valid YAML: {e}") from e
    return parse(raw, environ)


def parse(raw: dict, environ=None) -> Config:
    environ = os.environ if environ is None else environ
    if not isinstance(raw, dict):
        raise ConfigError("the configuration must be a YAML mapping")
    if "prometheus" in raw:
        raise ConfigError(
            "this is a v1 configuration (it has a 'prometheus:' section). Version 2 reads "
            "jenkins-testops-exporter instead of Prometheus and needs an 'exporter:' section. "
            f"Follow the migration guide: {MIGRATION_URL} "
            "(or keep running v1: image tag v1.0.0 / branch legacy/v1)."
        )
    ex = raw.get("exporter")
    if not isinstance(ex, dict) or not ex.get("url"):
        raise ConfigError("missing 'exporter.url' (for example http://jenkins-testops-exporter:9118)")
    url = str(ex["url"]).rstrip("/")
    if not url.startswith(("http://", "https://")):
        raise ConfigError("'exporter.url' must start with http:// or https://")
    exporter = ExporterConfig(
        url=url,
        timeout_seconds=float(ex.get("timeout_seconds", 30)),
        job=str(ex.get("job", "all") or "all"),
        type=str(ex.get("type", "") or ""),
    )

    g = raw.get("gemini") or {}
    api_key = str(g.get("api_key") or "")
    if _placeholder(api_key):
        api_key = ""
    api_key = api_key or environ.get("GEMINI_API_KEY", "") or environ.get("GOOGLE_API_KEY", "")
    gemini = GeminiConfig(
        api_key=api_key,
        model=str(g.get("model") or GeminiConfig.model),
        max_tests_per_run=int(g.get("max_tests_per_run", GeminiConfig.max_tests_per_run)),
        timeout_seconds=float(g.get("timeout_seconds", GeminiConfig.timeout_seconds)),
    )
    if gemini.max_tests_per_run < 0:
        raise ConfigError("'gemini.max_tests_per_run' cannot be negative")

    o = raw.get("output") or {}
    output = OutputConfig(
        directory=str(o.get("directory") or OutputConfig.directory),
        filename=str(o.get("filename") or OutputConfig.filename),
    )
    return Config(exporter=exporter, gemini=gemini, output=output)
