#!/usr/bin/env python3
"""Configuration for the agent-retry-lab Python agent + tool broker.

Loads ``config/run.yaml`` from the repository root (the harness owns that
file) and applies environment-variable overrides. Exposes a single
``get_config()`` used by ``agent.py`` and ``broker.py``.

This is a synthetic experiment: the workflow is a lab construct for
studying agent-retry semantics, not a production system. No real money
moves and no claim is made about any production payment system.

Secrets: no secret is ever stored in this config. The gateway agent key
is read from the ``AGENT_KEY`` environment variable by ``broker.py``
only, and the LLM key from ``GROQ_API_KEY`` by ``agent.py`` only.
Neither is ever printed.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

IMPLEMENTATIONS = ("baseline", "protected", "stronger")
ARMS = ("A", "B")

DEFAULTS = {
    "implementation": "baseline",
    "arm": "A",
    "scenario": 2,
    "seed": 0,
    "timeout_ms": 2000,
    "retry_budget": 3,
    "backoff_ms": 500,
    "observation_window_s": 60,
    "model": "llama-3.3-70b-versatile",
    "temperature": 0,
    "runs": 1,
    "run_id": "run-1",
    "gateway_url": "http://localhost:8080",
    "username": "agent",
}

# Environment-variable overrides, applied on top of run.yaml.
_ENV_OVERRIDES = {
    "GATEWAY_URL": "gateway_url",
    "AGENT_RETRY_IMPLEMENTATION": "implementation",
    "AGENT_RETRY_ARM": "arm",
    "AGENT_RETRY_SCENARIO": "scenario",
    "AGENT_RETRY_SEED": "seed",
    "AGENT_RETRY_TIMEOUT_MS": "timeout_ms",
    "AGENT_RETRY_RETRY_BUDGET": "retry_budget",
    "AGENT_RETRY_BACKOFF_MS": "backoff_ms",
    "AGENT_RETRY_OBSERVATION_WINDOW_S": "observation_window_s",
    "AGENT_RETRY_MODEL": "model",
    "AGENT_RETRY_TEMPERATURE": "temperature",
    "AGENT_RETRY_RUNS": "runs",
    "AGENT_RETRY_RUN_ID": "run_id",
    "AGENT_USERNAME": "username",
    # Harness sets this per agent instance (scenario 4 runs two agents
    # as agent-1 / agent-2 so their receipts stay attributable).
    "AGENT_RETRY_USERNAME": "username",
}

_INT_FIELDS = {
    "scenario", "seed", "timeout_ms", "retry_budget",
    "backoff_ms", "observation_window_s", "runs",
}
_FLOAT_FIELDS = {"temperature"}


@dataclass(frozen=True)
class Config:
    """Effective run configuration. ``retry_budget`` is the maximum number
    of attempts per step, including the first attempt (per the experiment
    design, the starting value is 3 attempts)."""

    implementation: str = "baseline"
    arm: str = "A"
    scenario: int = 2
    seed: int = 0
    timeout_ms: int = 2000
    retry_budget: int = 3
    backoff_ms: int = 500
    observation_window_s: int = 60
    model: str = "llama-3.3-70b-versatile"
    temperature: float = 0
    runs: int = 1
    run_id: str = "run-1"
    gateway_url: str = "http://localhost:8080"
    username: str = "agent"

    @property
    def timeout_s(self) -> float:
        """Agent timeout in seconds, for the HTTP client."""
        return self.timeout_ms / 1000.0

    @property
    def backoff_s(self) -> float:
        """Fixed backoff between retries, in seconds."""
        return self.backoff_ms / 1000.0


def find_config_path() -> Path:
    """Locate ``config/run.yaml``.

    Search order: ``AGENT_RETRY_CONFIG`` env var, then
    ``<repo-root>/config/run.yaml`` (repo root is the parent of this
    ``agent/`` directory), then ``./config/run.yaml`` from the working
    directory.
    """
    env_path = os.environ.get("AGENT_RETRY_CONFIG")
    if env_path:
        return Path(env_path)
    repo_root = Path(__file__).resolve().parent.parent
    candidate = repo_root / "config" / "run.yaml"
    if candidate.exists():
        return candidate
    cwd_candidate = Path.cwd() / "config" / "run.yaml"
    if cwd_candidate.exists():
        return cwd_candidate
    return candidate  # canonical location, for the error message


def _coerce(key: str, value):
    if key in _INT_FIELDS:
        return int(value)
    if key in _FLOAT_FIELDS:
        return float(value)
    return value


def _validate(values: dict) -> None:
    if values["implementation"] not in IMPLEMENTATIONS:
        raise ValueError(
            "implementation must be one of %s, got %r"
            % (", ".join(IMPLEMENTATIONS), values["implementation"]))
    if values["arm"] not in ARMS:
        raise ValueError(
            "arm must be one of %s, got %r"
            % (", ".join(ARMS), values["arm"]))
    if not 1 <= int(values["scenario"]) <= 6:
        raise ValueError(
            "scenario must be an integer 1-6, got %r" % values["scenario"])
    if int(values["timeout_ms"]) <= 0:
        raise ValueError("timeout_ms must be positive")
    if int(values["retry_budget"]) < 1:
        raise ValueError("retry_budget must be >= 1 (attempts, incl. first)")
    if int(values["backoff_ms"]) < 0:
        raise ValueError("backoff_ms must be >= 0")
    if int(values["observation_window_s"]) <= 0:
        raise ValueError("observation_window_s must be positive")
    if int(values["runs"]) < 1:
        raise ValueError("runs must be >= 1")
    if not str(values["run_id"]).strip():
        raise ValueError("run_id must be a non-empty string")


def get_config(path=None) -> Config:
    """Load the effective configuration from run.yaml + env overrides."""
    config_path = Path(path) if path else find_config_path()
    values = dict(DEFAULTS)
    if config_path.exists():
        with open(config_path, "r", encoding="utf-8") as fh:
            loaded = yaml.safe_load(fh) or {}
        if not isinstance(loaded, dict):
            raise ValueError(
                "config file %s must contain a YAML mapping" % config_path)
        for key, value in loaded.items():
            if key in DEFAULTS:
                values[key] = _coerce(key, value)
            # Unknown keys are ignored: the harness may carry extra fields.
    else:
        raise FileNotFoundError(
            "config file not found: %s (set AGENT_RETRY_CONFIG to override)"
            % config_path)
    for env_name, key in _ENV_OVERRIDES.items():
        raw = os.environ.get(env_name)
        if raw is not None and raw != "":
            values[key] = _coerce(key, raw)
    _validate(values)
    return Config(**{k: values[k] for k in DEFAULTS})


def effective_config_dict(config: Config) -> dict:
    """The full effective config as a plain dict. It contains no secret:
    credentials live only in environment variables and are never part of
    the config object."""
    return {
        "implementation": config.implementation,
        "arm": config.arm,
        "scenario": config.scenario,
        "seed": config.seed,
        "timeout_ms": config.timeout_ms,
        "retry_budget": config.retry_budget,
        "backoff_ms": config.backoff_ms,
        "observation_window_s": config.observation_window_s,
        "model": config.model,
        "temperature": config.temperature,
        "runs": config.runs,
        "run_id": config.run_id,
        "gateway_url": config.gateway_url,
        "username": config.username,
    }
