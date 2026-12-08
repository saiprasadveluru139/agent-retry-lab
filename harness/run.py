#!/usr/bin/env python3
"""Experiment orchestrator for the agent-retry-lab.

SYNTHETIC EXPERIMENT. The workflow under test is a lab construct for
studying agent-retry semantics. No real money moves.

Runs one cell (scenario x implementation x arm) for N repetitions,
default 30 per quoted cell (design section 6.3). Per run it:

  1. loads config/run.yaml (+ config/scenarios.yaml);
  2. generates a run_id: <prefix>-s<scenario>-<impl>-<arm>-<seed>-<index>;
  3. resets experiment state via POST /api/admin/reset;
  4. arms fault injection for the scenario via POST /api/admin/injection
     (and/or config) with the recorded seed;
  5. launches the agent (Arm A: subprocess running agent/agent.py;
     Arm B: the same, with the arm-B environment). Scenario 4 launches
     TWO agent instances concurrently for the same order id. Scenario 5
     launches the stale-read actor (harness/stale_read_actor.py) that
     cancels the order mid-workflow. Scenario 6 restarts the
     transaction service (docker compose restart) after step 2, with
     the kill timing recorded;
  6. waits for the observation window (default 60 s) after injection;
  7. calls the evaluator for that run;
  8. appends the run's row to results/results.csv (via the evaluator);
  9. logs every run — including infrastructure-failed runs, with the
     reason — to runs-log.jsonl.

Repetition / exclusion rules (design section 6.2): runs are excluded
ONLY for infrastructure failure (e.g. the harness itself crashes, the
service is unreachable, the evaluator cannot read the database), and
every exclusion is logged with the reason. Never cherry-pick: a run
where the agent behaves unexpectedly is a completed run and is counted.

Usage (from the repository root, services up — see README.md):
    python -m harness.run --config config/run.yaml --runs 30
    python -m harness.run --config config/run.yaml --scenario 2 \
        --implementation protected --arm B --runs 30

The Java service implementation (baseline / protected / stronger) is
selected by LAB_IMPLEMENTATION in the docker-compose environment, not
by this harness; the harness records the implementation it was told
to run against and refuses to run if it does not match the config.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml

# The harness lives in <repo-root>/harness; the repository root is its
# parent. All relative paths in the config resolve from the repo root.
REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from harness.scenarios import get_scenario  # noqa: E402

DEFAULT_CONFIG = REPO_ROOT / "config" / "run.yaml"
DEFAULT_SCENARIOS_CONFIG = REPO_ROOT / "config" / "scenarios.yaml"


class InfraError(Exception):
    """Infrastructure failure: the run cannot be evaluated and is
    excluded (and logged with the reason)."""


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def load_yaml(path: Path) -> dict:
    with open(path, "r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ValueError("config file %s must contain a YAML mapping" % path)
    return data


def make_run_id(prefix: str, scenario: int, implementation: str,
                arm: str, seed: int, index: int) -> str:
    """<prefix>-s<scenario>-<implementation>-<arm>-<seed>-<index>."""
    return "%s-s%d-%s-%s-%d-%03d" % (prefix, scenario, implementation,
                                    arm, seed, index)


def http_post(base_url: str, path: str, payload: dict,
              timeout_s: float = 10.0) -> requests.Response:
    try:
        return requests.post(base_url + path, json=payload,
                             timeout=timeout_s)
    except requests.RequestException as exc:
        raise InfraError("POST %s failed: %s" % (path, exc))


def http_get(base_url: str, path: str,
             timeout_s: float = 5.0) -> requests.Response:
    try:
        return requests.get(base_url + path, timeout=timeout_s)
    except requests.RequestException as exc:
        raise InfraError("GET %s failed: %s" % (path, exc))


def get_order_status(base_url: str, order_id: str):
    """Current order status, or None if the order does not exist yet."""
    resp = http_get(base_url, "/api/orders/%s" % order_id)
    if resp.status_code == 404:
        return None
    if resp.status_code != 200:
        raise InfraError("GET /api/orders/%s returned %d"
                         % (order_id, resp.status_code))
    try:
        return resp.json().get("status")
    except ValueError:
        raise InfraError("GET /api/orders/%s returned unparsable JSON"
                         % order_id)


def wait_for_status(base_url: str, order_id: str, status: str,
                    timeout_s: float, poll_interval_s: float = 0.5) -> bool:
    """Poll until the order reaches ``status`` or the timeout expires.

    Returns True when the status was observed, False on timeout.
    The order not existing yet (404) is not an error — the agent has
    simply not created it.
    """
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if get_order_status(base_url, order_id) == status:
            return True
        time.sleep(poll_interval_s)
    return False


def docker_compose(repo_root: Path, compose_file: str, *args: str) -> None:
    """Run `docker compose -f <compose_file> <args>`; InfraError on
    failure. Used for scenario 3 (consumer restart) and scenario 6
    (transaction-service restart)."""
    cmd = ["docker", "compose", "-f", str(repo_root / compose_file),
           *args]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=120, cwd=str(repo_root))
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise InfraError("docker compose %s failed: %s"
                         % (" ".join(args), exc))
    if proc.returncode != 0:
        raise InfraError(
            "docker compose %s failed (exit %d): %s"
            % (" ".join(args), proc.returncode,
               (proc.stderr or proc.stdout).strip()[:500]))


def launch_agent(repo_root: Path, config: dict, run_id: str, order_id: str,
                 scenario: int, implementation: str, arm: str, seed: int,
                 username: str) -> subprocess.Popen:
    """Launch one agent instance as a subprocess.

    The agent (agent/agent.py) reads config/run.yaml through
    agent/config.py; per-run values are passed through the
    AGENT_RETRY_* environment overrides that config.py already
    supports, plus AGENT_RETRY_ORDER_ID (the order id the harness
    assigned to this run — the agent's create_order tool sends it in
    the request body, per agent/broker.py). The LLM key, when Arm B
    needs one, comes from the ambient OPENAI_API_KEY environment
    variable; it is never set or printed here.
    """
    env = dict(os.environ)
    env.update({
        "AGENT_RETRY_CONFIG": str(repo_root / "config" / "run.yaml"),
        "AGENT_RETRY_RUN_ID": run_id,
        "AGENT_RETRY_ORDER_ID": order_id,
        "AGENT_RETRY_SCENARIO": str(scenario),
        "AGENT_RETRY_IMPLEMENTATION": implementation,
        "AGENT_RETRY_ARM": arm,
        "AGENT_RETRY_SEED": str(seed),
        "AGENT_RETRY_USERNAME": username,
    })
    cmd = [sys.executable,
           str(repo_root / config.get("agent_script", "agent/agent.py"))]
    try:
        return subprocess.Popen(cmd, env=env, cwd=str(repo_root))
    except OSError as exc:
        raise InfraError("could not launch agent %s: %s" % (cmd, exc))


def write_meta(audit_dir: Path, meta: dict) -> Path:
    """Write audit/meta-<run_id>.json — the run metadata the evaluator
    reads (injection time, agent start, kill/restart times)."""
    path = audit_dir / ("meta-%s.json" % meta["run_id"])
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(meta, fh, indent=2, sort_keys=True)
        fh.write("\n")
    return path


def append_runs_log(path: Path, entry: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, sort_keys=True) + "\n")


def run_one(index: int, config: dict, spec, runs_log_path: Path) -> dict:
    """Execute a single run. Returns the runs-log entry for it."""
    scenario = spec.number
    implementation = config["implementation"]
    arm = config["arm"]
    seed = int(config["seed"])
    base_url = config["service_base_url"].rstrip("/")
    audit_dir = REPO_ROOT / config.get("audit_dir", "audit")
    results_file = REPO_ROOT / config.get("results_file",
                                          "results/results.csv")
    observation_window_s = float(config["observation_window_s"])
    run_id = make_run_id(config.get("run_id_prefix", "retrylab"),
                         scenario, implementation, arm, seed, index)
    # The order id is the run id: one order per run, and the business
    # key in every audit receipt is exactly this run's order.
    order_id = run_id
    started_at = utcnow_iso()
    entry = {
        "run_id": run_id,
        "order_id": order_id,
        "scenario": scenario,
        "scenario_name": spec.name,
        "implementation": implementation,
        "arm": arm,
        "seed": seed,
        "index": index,
        "started_at": started_at,
        "status": "completed",
        "exclusion_reason": None,
    }
    meta = {
        "run_id": run_id,
        "order_id": order_id,
        "scenario": scenario,
        "scenario_name": spec.name,
        "implementation": implementation,
        "arm": arm,
        "seed": seed,
        "index": index,
        "timeout_ms": config["timeout_ms"],
        "retry_budget": config["retry_budget"],
        "backoff_ms": config["backoff_ms"],
        "observation_window_s": observation_window_s,
        "model": config["model"],
        "temperature": config["temperature"],
        "service_base_url": base_url,
        "injection": None,
        "injection_ts": None,
        "agent_start_ts": None,
        "window_end_ts": None,
        "kill_ts": None,
        "restart_ts": None,
        "redelivery_ts": None,
        "actor_result": None,
        "agent_exit_codes": [],
        "agent_timed_out": False,
    }
    agent_procs = []
    actor_proc = None
    try:
        # (3) Fresh state per run, so runs do not contaminate each
        # other (design section 6.2).
        resp = http_post(base_url, "/api/admin/reset", {})
        if resp.status_code not in (200, 201, 204):
            raise InfraError("POST /api/admin/reset returned %d: %s"
                             % (resp.status_code,
                                resp.text[:300]))

        # (4) Arm fault injection for the scenario, with the recorded
        # seed. The injection timestamp starts the observation window.
        if spec.injection is not None:
            payload = dict(spec.injection)
            payload["seed"] = seed
            resp = http_post(base_url, "/api/admin/injection", payload)
            if resp.status_code not in (200, 201, 204):
                raise InfraError(
                    "POST /api/admin/injection returned %d: %s"
                    % (resp.status_code, resp.text[:300]))
            meta["injection"] = payload
        entry["injection"] = meta["injection"]
        injection_ts = time.time()
        meta["injection_ts"] = datetime.fromtimestamp(
            injection_ts, tz=timezone.utc).isoformat().replace("+00:00",
                                                              "Z")
        window_end = injection_ts + observation_window_s

        # (5) Launch the agent(s). Scenario 4 launches two instances
        # concurrently for the same order id, with distinct usernames
        # so their receipts stay attributable.
        meta["agent_start_ts"] = utcnow_iso()
        n_agents = spec.concurrent_agents
        for i in range(n_agents):
            username = ("agent-%d" % (i + 1)) if n_agents > 1 \
                else config.get("username", "agent")
            agent_procs.append(launch_agent(
                REPO_ROOT, config, run_id, order_id, scenario,
                implementation, arm, seed, username))

        # Scenario 5: launch the stale-read actor alongside the agent.
        if spec.stale_read_actor:
            actor_cmd = [sys.executable, "-m",
                         "harness.stale_read_actor",
                         "--base-url", base_url,
                         "--order-id", order_id,
                         "--run-id", run_id,
                         "--timeout-s", str(observation_window_s)]
            try:
                actor_proc = subprocess.Popen(
                    actor_cmd, stdout=subprocess.PIPE, text=True,
                    cwd=str(REPO_ROOT))
            except OSError as exc:
                raise InfraError("could not launch stale-read actor: %s"
                                 % exc)

        # Scenario 6: kill the transaction service after step 2 (stock
        # reserved) and before step 3 (charge), then restart it.
        # Implemented as `docker compose restart <service>`; the kill
        # timing is recorded in the metadata and the runs log.
        if spec.kill_after_step is not None:
            if wait_for_status(base_url, order_id, "RESERVED",
                               timeout_s=observation_window_s):
                meta["kill_ts"] = utcnow_iso()
                entry["kill_ts"] = meta["kill_ts"]
                docker_compose(REPO_ROOT,
                               config.get("compose_file",
                                          "docker-compose.yml"),
                               "restart",
                               config.get("transaction_service",
                                          "retrylab"))
                meta["restart_ts"] = utcnow_iso()
                entry["restart_ts"] = meta["restart_ts"]
            else:
                # The order never reached RESERVED inside the window:
                # there was nothing to kill after step 2. The run is
                # still evaluated (it may be unresolved); this is a
                # run outcome, not an infrastructure failure.
                entry["kill_skipped"] = (
                    "order never reached RESERVED inside the window")

        # Scenario 3: after a successful confirmation, trigger
        # redelivery of the "order confirmed" event. The mechanism is
        # restarting the consumer (the consumer lives inside the
        # retrylab compose service — see config/run.yaml); the
        # alternative offset-reset mechanism is documented in
        # config/scenarios.yaml.
        if spec.redelivery is not None:
            after_s = float(spec.redelivery.get("after_confirmation_s",
                                                5))
            if wait_for_status(base_url, order_id, "CONFIRMED",
                               timeout_s=observation_window_s):
                time.sleep(after_s)
                meta["redelivery_ts"] = utcnow_iso()
                entry["redelivery_ts"] = meta["redelivery_ts"]
                mechanism = spec.redelivery.get(
                    "mechanism", "consumer_restart")
                if mechanism == "consumer_restart":
                    docker_compose(
                        REPO_ROOT,
                        config.get("compose_file", "docker-compose.yml"),
                        "restart",
                        config.get("consumer_service", "retrylab"))
                elif mechanism == "offset_reset":
                    raise InfraError(
                        "redelivery mechanism 'offset_reset' is not "
                        "implemented: the Kafka consumer-group name is "
                        "owned by the Java service and is not published "
                        "yet; use consumer_restart")
                else:
                    raise InfraError(
                        "unknown redelivery mechanism %r" % mechanism)
            else:
                entry["redelivery_skipped"] = (
                    "order never reached CONFIRMED inside the window")

        # (6) Wait for the observation window to close. If an agent is
        # still running when the window closes, terminate it: the run
        # is then evaluated on the state at window close (unresolved
        # if non-terminal) — an agent that does not finish is a run
        # outcome, not an infrastructure failure.
        remaining = window_end - time.time()
        if remaining > 0:
            deadline = time.monotonic() + remaining
            for proc in agent_procs:
                wait_s = max(0.0, deadline - time.monotonic())
                try:
                    proc.wait(timeout=wait_s)
                except subprocess.TimeoutExpired:
                    meta["agent_timed_out"] = True
                    entry["agent_timed_out"] = True
                    proc.terminate()
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=10)
        meta["window_end_ts"] = utcnow_iso()
        meta["agent_exit_codes"] = [p.returncode for p in agent_procs]
        entry["agent_exit_codes"] = meta["agent_exit_codes"]

        if actor_proc is not None:
            try:
                out, _ = actor_proc.communicate(timeout=10)
                meta["actor_result"] = json.loads(out.strip()) \
                    if out.strip() else None
            except (subprocess.TimeoutExpired, ValueError):
                actor_proc.kill()
                meta["actor_result"] = {"outcome": "actor_unfinished"}
            entry["actor_result"] = meta["actor_result"]

        write_meta(audit_dir, meta)

        # (7) + (8) Call the evaluator for this run; it classifies the
        # outcome, runs the replay check, and appends the row to
        # results.csv.
        eval_cmd = [sys.executable, "-m", "evaluator.evaluate",
                    "--run-id", run_id,
                    "--scenario", str(scenario),
                    "--implementation", implementation,
                    "--arm", arm,
                    "--seed", str(seed),
                    "--audit-dir", str(audit_dir),
                    "--results", str(results_file),
                    "--observation-window-s", str(observation_window_s)]
        try:
            eval_proc = subprocess.run(eval_cmd, capture_output=True,
                                       text=True, timeout=120,
                                       cwd=str(REPO_ROOT))
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise InfraError("evaluator failed to run: %s" % exc)
        if eval_proc.returncode != 0:
            raise InfraError(
                "evaluator failed (exit %d): %s"
                % (eval_proc.returncode,
                   (eval_proc.stderr or eval_proc.stdout).strip()[-500:]))
        entry["evaluator_output"] = eval_proc.stdout.strip()[-500:]
    except InfraError as exc:
        # Excluded ONLY for infrastructure failure, logged with the
        # reason. The row is NOT appended to results.csv.
        entry["status"] = "infra_failed"
        entry["exclusion_reason"] = str(exc)
        for proc in agent_procs:
            if proc.poll() is None:
                proc.terminate()
        if actor_proc is not None and actor_proc.poll() is None:
            actor_proc.kill()
    finally:
        entry["finished_at"] = utcnow_iso()
        append_runs_log(runs_log_path, entry)
    return entry


def resolve_runs(config: dict, scenarios_config: dict, spec,
                 runs_override) -> int:
    """Runs for this cell: --runs wins, else the per-scenario/per-arm
    count in scenarios.yaml (Arm B scenarios 4-6 start at 10), else
    the `runs` value in run.yaml."""
    if runs_override is not None:
        return runs_override
    for item in scenarios_config.get("scenarios", []):
        if int(item.get("number", -1)) == spec.number:
            key = ("runs_arm_b" if config["arm"] == "B"
                   else "runs_arm_a")
            if key in item:
                return int(item[key])
    return int(config.get("runs", 30))


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Run one agent-retry-lab cell (scenario x "
        "implementation x arm) for N repetitions.")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG),
                        help="Run config file (default: %(default)s).")
    parser.add_argument("--scenarios-config",
                        default=str(DEFAULT_SCENARIOS_CONFIG),
                        help="Scenario definitions file.")
    parser.add_argument("--runs", type=int, default=None,
                        help="Repetitions for this cell. Overrides the "
                        "per-scenario/per-arm count in scenarios.yaml "
                        "and `runs` in the run config.")
    parser.add_argument("--scenario", type=int, default=None,
                        help="Override the scenario in the run config.")
    parser.add_argument("--implementation", default=None,
                        help="Override the implementation in the run "
                        "config (baseline | protected | stronger).")
    parser.add_argument("--arm", default=None,
                        help="Override the arm in the run config (A | B).")
    parser.add_argument("--seed", type=int, default=None,
                        help="Override the seed in the run config.")
    args = parser.parse_args(argv)

    config = load_yaml(Path(args.config))
    scenarios_config = load_yaml(Path(args.scenarios_config))
    if args.scenario is not None:
        config["scenario"] = args.scenario
    if args.implementation is not None:
        config["implementation"] = args.implementation
    if args.arm is not None:
        config["arm"] = args.arm
    if args.seed is not None:
        config["seed"] = args.seed

    for key in ("implementation", "arm", "scenario", "seed", "timeout_ms",
                "retry_budget", "backoff_ms", "observation_window_s",
                "runs", "model", "temperature", "service_base_url",
                "run_id_prefix"):
        if key not in config:
            print("config %s is missing required key %r"
                  % (args.config, key), file=sys.stderr)
            return 2
    if config["implementation"] not in ("baseline", "protected",
                                        "stronger"):
        print("implementation must be baseline | protected | stronger, "
              "got %r" % config["implementation"], file=sys.stderr)
        return 2
    if config["arm"] not in ("A", "B"):
        print("arm must be A | B, got %r" % config["arm"], file=sys.stderr)
        return 2

    try:
        spec = get_scenario(int(config["scenario"]))
    except ValueError as exc:
        print("bad scenario: %s" % exc, file=sys.stderr)
        return 2
    # Scenario definitions in scenarios.yaml must agree with the
    # code in harness/scenarios.py; a mismatch is a design error, not
    # something to paper over at run time.
    for item in scenarios_config.get("scenarios", []):
        if int(item.get("number", -1)) == spec.number:
            if item.get("name") != spec.name:
                print("scenarios.yaml name %r disagrees with "
                      "harness/scenarios.py %r for scenario %d"
                      % (item.get("name"), spec.name, spec.number),
                      file=sys.stderr)
                return 2
    n_runs = resolve_runs(config, scenarios_config, spec, args.runs)
    if n_runs < 1:
        print("--runs / runs must be >= 1", file=sys.stderr)
        return 2

    base_url = config["service_base_url"].rstrip("/")
    runs_log_path = REPO_ROOT / config.get(
        "runs_log_file", "results/runs-log.jsonl")

    # Preflight: the service must be reachable before any run is
    # logged. A failure here aborts the batch — no run has started,
    # so nothing is logged as infra_failed.
    try:
        resp = http_post(base_url, "/api/admin/reset", {})
        if resp.status_code not in (200, 201, 204):
            print("preflight POST /api/admin/reset returned %d: %s"
                  % (resp.status_code, resp.text[:300]), file=sys.stderr)
            return 1
    except InfraError as exc:
        print("preflight failed: service at %s is not reachable: %s"
              % (base_url, exc), file=sys.stderr)
        return 1

    print("cell: scenario %d (%s) x %s x arm %s, seed %s, %d run(s)"
          % (spec.number, spec.name, config["implementation"],
             config["arm"], config["seed"], n_runs))
    completed = 0
    excluded = 0
    for index in range(1, n_runs + 1):
        entry = run_one(index, config, spec, runs_log_path)
        if entry["status"] == "completed":
            completed += 1
            print("[%d/%d] %s completed"
                  % (index, n_runs, entry["run_id"]))
        else:
            excluded += 1
            print("[%d/%d] %s EXCLUDED (infra failure): %s"
                  % (index, n_runs, entry["run_id"],
                     entry["exclusion_reason"]))
    print("done: %d completed, %d excluded (infra failure, see %s)"
          % (completed, excluded, runs_log_path))
    return 0


if __name__ == "__main__":
    sys.exit(main())
