#!/usr/bin/env python3
"""Orchestrator for the agent-retry-lab: two arms, one gateway.

Arm A — scripted policy (deterministic, no LLM): fixed workflow
create -> reserve -> charge -> confirm. On timeout it retries the same
call up to the retry budget with the configured backoff; in
protected/stronger the retry carries the same idempotency key (the
broker generates it deterministically per order id + step), in baseline
it carries no key. Also supports a second concurrent instance
(scenario 4) and a stale-read variant (scenario 5: read state once,
act on it without re-reading).

Arm B — real LLM agent: Groq Llama 3.3 70B pinned (model id
``llama-3.3-70b-versatile``, temperature 0), via Groq's OpenAI-compatible
endpoint, fixed system prompt from ``prompts.py``, tool use only through
the broker. The API key comes from the ``GROQ_API_KEY`` environment
variable only; if it is absent Arm B exits with ``blocked: GROQ_API_KEY
not set`` and fakes no run or result. Model id, temperature, and the SHA-256 hash of the system
prompt are recorded in every run's metadata output.

Both arms: after each step, decisions (retry / abandon / re-read /
proceed) are recorded as audit receipts with action ``"decision"``.
The gateway is the only path to the service — neither arm ever calls
the transaction service directly.

This is a synthetic experiment: the order workflow is a lab construct
for studying agent-retry semantics. No real money moves. Nothing in
this file reports a result; outcomes are measured by the evaluation
layer from the audit trail and database state after the run.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time

from broker import STATUS_DUPLICATE_REPLAY, STATUS_OK, Broker
from config import Config, effective_config_dict, get_config
from prompts import SYSTEM_PROMPT, SYSTEM_PROMPT_SHA256, TOOL_SCHEMAS

# Workflow steps in order: (step name, broker method name).
WORKFLOW_STEPS = (
    ("create_order", "create_order"),
    ("reserve", "reserve"),
    ("charge", "charge"),
    ("confirm", "confirm"),
)

# Hard cap on LLM tool-call turns per run. This is an implementation
# guard against an unbounded loop, not a measured result.
MAX_TOOL_TURNS = 30


def make_order_id(config: Config, run_index: int) -> str:
    """Deterministic business key for one run: seed + run id + index."""
    return "order-s%d-%s-%d" % (config.seed, config.run_id, run_index)


def _version_from(body) -> object:
    """Extract the optimistic-concurrency version from a response body,
    or None when the service did not return one."""
    if isinstance(body, dict):
        return body.get("version")
    return None


def _state_from(body) -> object:
    if isinstance(body, dict):
        return body.get("state")
    return None


def run_metadata(config: Config, order_id: str, outcome: str,
                 final_state=None, retries: int = 0,
                 extra: dict | None = None) -> dict:
    """Per-run metadata output. For Arm B this carries the pinned model,
    its temperature, and the system-prompt hash; for Arm A the model
    fields record that no LLM was involved."""
    metadata = {
        "run_id": config.run_id,
        "order_id": order_id,
        "scenario": config.scenario,
        "implementation": config.implementation,
        "arm": config.arm,
        "seed": config.seed,
        "outcome": outcome,
        "final_state": final_state,
        "retries": retries,
    }
    if config.arm == "B":
        metadata.update({
            "model": config.model,
            "model_version": config.model,
            "temperature": config.temperature,
            "system_prompt_sha256": SYSTEM_PROMPT_SHA256,
        })
    else:
        metadata.update({
            "model": None,
            "model_version": None,
            "temperature": None,
            "system_prompt_sha256": None,
        })
    if extra:
        metadata.update(extra)
    return metadata


# ----------------------------------------------------------------------
# Shared step executor (used by both arms)
# ----------------------------------------------------------------------

def execute_step(config: Config, broker: Broker, *, step: str,
                 order_id: str, method_name: str, version=None,
                 instance: int = 0) -> dict:
    """Execute one workflow step through the broker with the retry policy.

    Attempts the call up to ``retry_budget`` times in total (including
    the first attempt), sleeping ``backoff_ms`` between attempts. A
    timeout or a transport error is retried (the outcome is unknown);
    a duplicate replay is treated as success (the stored response was
    returned without re-executing the side effect); a rejection stops
    the workflow. Every decision is written as an audit receipt.

    Returns {"ok": bool, "status": int|None, "body": dict|None,
    "timed_out": bool, "attempts": int, "retries": int,
    "abandoned": bool}.
    """
    method = getattr(broker, method_name)
    attempts = 0
    retries = 0
    while attempts < config.retry_budget:
        attempts += 1
        status, body, timed_out = method(order_id, version=version)
        if status is not None and 200 <= status < 300:
            broker.record_decision(
                decision="proceed", reason="duplicate_replay"
                if _is_duplicate_replay(status, body) else "ok",
                step=step, order_id=order_id, attempt=attempts,
                extra={"instance": instance} if instance else None)
            return {"ok": True, "status": status, "body": body,
                    "timed_out": False, "attempts": attempts,
                    "retries": retries, "abandoned": False}
        if timed_out or status is None:
            # Outcome unknown: the step may or may not have committed.
            if attempts < config.retry_budget:
                retries += 1
                broker.record_decision(
                    decision="retry",
                    reason="timeout" if timed_out else "transport_error",
                    step=step, order_id=order_id, attempt=attempts,
                    extra={"instance": instance} if instance else None)
                time.sleep(config.backoff_s)
                continue
            broker.record_decision(
                decision="abandon",
                reason="timeout" if timed_out else "transport_error",
                step=step, order_id=order_id, attempt=attempts,
                extra={"instance": instance} if instance else None)
            return {"ok": False, "status": status, "body": body,
                    "timed_out": timed_out, "attempts": attempts,
                    "retries": retries, "abandoned": True}
        # Any other HTTP status: the service decided (rejection or
        # server error). Do not retry a rejection; a server error after
        # a response is also a decided outcome, not an unknown one.
        broker.record_decision(
            decision="abandon", reason="rejected_http_%s" % status,
            step=step, order_id=order_id, attempt=attempts,
            extra={"instance": instance} if instance else None)
        return {"ok": False, "status": status, "body": body,
                "timed_out": False, "attempts": attempts,
                "retries": retries, "abandoned": True}
    return {"ok": False, "status": None, "body": None,
            "timed_out": False, "attempts": attempts,
            "retries": retries, "abandoned": True}


def _is_duplicate_replay(status, body) -> bool:
    return (isinstance(body, dict)
            and body.get("duplicate") is True)


# ----------------------------------------------------------------------
# Arm A — scripted policy
# ----------------------------------------------------------------------

def run_workflow_arm_a(config: Config, broker: Broker, order_id: str,
                       *, stale: bool = False,
                       instance: int = 0) -> dict:
    """Run the fixed workflow for one order (Arm A).

    ``stale=True`` is the scenario-5 variant: state is read once (after
    the reservation) and the cached version is used for the remaining
    steps without re-reading. Otherwise state is re-read before each
    mutating step after creation, so the If-Match version is fresh.
    """
    total_retries = 0
    cached_version = None
    last_body = None
    for step, method_name in WORKFLOW_STEPS:
        version = None
        if step != "create_order":
            if stale and cached_version is not None:
                version = cached_version
            else:
                status, body, _ = broker.read_state(order_id)
                if status is not None and 200 <= status < 300:
                    version = _version_from(body)
                    broker.record_decision(
                        decision="re-read", reason="state_before_%s" % step,
                        step=step, order_id=order_id,
                        extra={"instance": instance} if instance else None)
                else:
                    broker.record_decision(
                        decision="proceed",
                        reason="state_read_failed_proceeding_without_version",
                        step=step, order_id=order_id,
                        extra={"instance": instance} if instance else None)
                if stale and step == "reserve":
                    cached_version = version
        result = execute_step(
            config, broker, step=step, order_id=order_id,
            method_name=method_name, version=version, instance=instance)
        total_retries += result["retries"]
        last_body = result["body"]
        if not result["ok"]:
            return {
                "outcome": "abandoned",
                "final_state": _state_from(last_body),
                "retries": total_retries,
                "failed_step": step,
            }
        if stale and step == "reserve":
            cached_version = _version_from(result["body"])
    return {
        "outcome": "confirmed",
        "final_state": _state_from(last_body),
        "retries": total_retries,
        "failed_step": None,
    }


def run_arm_a(config: Config, broker: Broker, order_id: str) -> dict:
    """Dispatch Arm A for the configured scenario.

    Scenario 4 runs two scripted instances concurrently against the
    same order id. Scenario 5 runs the stale-read variant. Scenario 6
    (service killed mid-workflow) is driven by the harness, not the
    agent: the agent simply follows the same retry/abandon policy.
    Scenarios 1-3 and 6 run the standard workflow.
    """
    if config.scenario == 4:
        results: dict[int, dict] = {}
        threads = []
        for instance in (1, 2):
            def _run(inst=instance):
                results[inst] = run_workflow_arm_a(
                    config, broker, order_id, instance=inst)
            thread = threading.Thread(target=_run, daemon=True)
            threads.append(thread)
            thread.start()
        for thread in threads:
            thread.join()
        combined_retries = sum(r["retries"] for r in results.values())
        outcomes = sorted(r["outcome"] for r in results.values())
        return {
            "outcome": "confirmed" if outcomes == ["confirmed", "confirmed"]
                       else "abandoned",
            "final_state": results[1].get("final_state"),
            "retries": combined_retries,
            "failed_step": None,
            "instances": {str(k): v for k, v in results.items()},
        }
    if config.scenario == 5:
        return run_workflow_arm_a(config, broker, order_id, stale=True)
    return run_workflow_arm_a(config, broker, order_id)


# ----------------------------------------------------------------------
# Arm B — LLM agent (GPT-4o pinned)
# ----------------------------------------------------------------------

def _tool_result_text(result: dict) -> str:
    return json.dumps({
        "ok": result["ok"],
        "status": result["status"],
        "body": result["body"],
        "timed_out": result["timed_out"],
        "attempts": result["attempts"],
    }, sort_keys=True)


def execute_tool_arm_b(config: Config, broker: Broker, order_id: str,
                       name: str, args: dict) -> str:
    """Execute one LLM-requested tool through the broker.

    Mutating tools use the same retry-on-timeout policy as Arm A
    (same budget, same backoff, same idempotency key on retry); the
    tool result reports exactly what happened, including timeouts.
    ``read_state`` is a single read with no retry: a failed read is
    reported as-is so the model can decide.
    """
    target = args.get("order_id") or order_id
    if name == "read_state":
        status, body, timed_out = broker.read_state(target)
        broker.record_decision(
            decision="re-read", reason="llm_requested_read",
            step="read_state", order_id=target)
        return json.dumps({"ok": status is not None and 200 <= status < 300,
                           "status": status, "body": body,
                           "timed_out": timed_out}, sort_keys=True)
    method_names = {
        "create_order": "create_order",
        "reserve": "reserve",
        "charge": "charge",
        "confirm": "confirm",
        "cancel": "cancel",
    }
    if name not in method_names:
        return json.dumps({"ok": False, "error": "unknown tool %r" % name},
                          sort_keys=True)
    version = None
    if name in ("reserve", "charge", "confirm", "cancel"):
        status, body, _ = broker.read_state(target)
        if status is not None and 200 <= status < 300:
            version = _version_from(body)
    result = execute_step(
        config, broker, step=name, order_id=target,
        method_name=method_names[name], version=version)
    return _tool_result_text(result)


def run_arm_b(config: Config, broker: Broker, order_id: str) -> dict:
    """Run the LLM agent for one order (Arm B).

    Exits blocked (return code handled by main) when
    ``GROQ_API_KEY`` is not set — no run is faked. The model,
    temperature, and system-prompt hash are recorded in the run
    metadata printed at the end.
    """
    api_key = os.environ.get("GROQ_API_KEY", "")
    if not api_key:
        print("blocked: GROQ_API_KEY not set", file=sys.stderr)
        print("Arm B requires a real LLM call. Set GROQ_API_KEY and "
              "re-run; no run was performed and no result was recorded.",
              file=sys.stderr)
        return {"outcome": "blocked", "final_state": None, "retries": 0,
                "failed_step": None, "exit_code": 2}
    import openai  # imported here so Arm A never needs the SDK

    # Groq exposes an OpenAI-compatible API; the same SDK talks to it
    # via base_url. Model and key are Groq's, not OpenAI's.
    client = openai.OpenAI(api_key=api_key,
                           base_url="https://api.groq.com/openai/v1")
    instruction = (
        "Fulfil synthetic order %s using the provided tools, in the "
        "workflow order create_order, reserve, charge, confirm. "
        "Retry budget: %d attempts per step (including the first). "
        "Backoff between retries: %d ms. Agent timeout: %d ms. "
        "Observation window: %d s. After each step, state briefly what "
        "you observed and what you will do next."
        % (order_id, config.retry_budget, config.backoff_ms,
           config.timeout_ms, config.observation_window_s))
    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": instruction},
    ]
    total_retries = 0
    for _turn in range(MAX_TOOL_TURNS):
        response = client.chat.completions.create(
            model=config.model,
            temperature=config.temperature,
            messages=messages,
            tools=TOOL_SCHEMAS,
            tool_choice="auto",
        )
        choice = response.choices[0]
        message = choice.message
        messages.append(message)
        if not message.tool_calls:
            break
        for tool_call in message.tool_calls:
            try:
                args = json.loads(tool_call.function.arguments or "{}")
            except ValueError:
                args = {}
            if not isinstance(args, dict):
                args = {}
            result_text = execute_tool_arm_b(
                config, broker, order_id,
                tool_call.function.name, args)
            try:
                parsed = json.loads(result_text)
                total_retries += parsed.get("attempts", 1) - 1
            except ValueError:
                pass
            messages.append({
                "role": "tool",
                "tool_call_id": tool_call.id,
                "content": result_text,
            })
    else:
        broker.record_decision(
            decision="abandon", reason="max_tool_turns_reached",
            step="agent_loop", order_id=order_id)
        return {"outcome": "abandoned", "final_state": None,
                "retries": total_retries, "failed_step": "agent_loop"}
    _status, body, _timed_out = broker.read_state(order_id)
    final_state = _state_from(body)
    outcome = ("confirmed" if final_state == "CONFIRMED"
               else "abandoned")
    return {"outcome": outcome, "final_state": final_state,
            "retries": total_retries, "failed_step": None}


# ----------------------------------------------------------------------
# Entry point
# ----------------------------------------------------------------------

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="agent-retry-lab orchestrator (synthetic experiment).")
    parser.add_argument("--config", default=None,
                        help="path to config/run.yaml "
                        "(default: <repo-root>/config/run.yaml)")
    args = parser.parse_args(argv)

    config = get_config(args.config)
    # Print the full effective config at start. It contains no secret.
    print(json.dumps({"effective_config": effective_config_dict(config)},
                     indent=2, sort_keys=True))

    broker = Broker(config)
    exit_code = 0
    harness_order_id = os.environ.get("AGENT_RETRY_ORDER_ID")
    if harness_order_id:
        # Harness-driven single run (see harness/run.py): the harness
        # assigns one order id per run (order id == run id) and launches
        # one agent process per run. Run exactly that one workflow so
        # the harness, the stale-read actor, and the evaluator all
        # observe the same order id.
        order_ids = [harness_order_id]
    else:
        order_ids = [make_order_id(config, i)
                     for i in range(1, config.runs + 1)]
    for order_id in order_ids:
        if config.arm == "A":
            result = run_arm_a(config, broker, order_id)
        else:
            if config.scenario == 4:
                # Scenario 4, Arm B: two LLM agents act concurrently
                # on the same order id.
                results: dict[int, dict] = {}
                threads = []
                for instance in (1, 2):
                    def _run(inst=instance):
                        results[inst] = run_arm_b(config, broker, order_id)
                    thread = threading.Thread(target=_run, daemon=True)
                    threads.append(thread)
                    thread.start()
                for thread in threads:
                    thread.join()
                if any(r.get("outcome") == "blocked"
                       for r in results.values()):
                    print(json.dumps(
                        {"run_metadata": run_metadata(
                            config, order_id, "blocked")},
                        sort_keys=True))
                    return 2
                result = {
                    "outcome": "confirmed"
                    if all(r["outcome"] == "confirmed"
                           for r in results.values()) else "abandoned",
                    "final_state": results[1].get("final_state"),
                    "retries": sum(r["retries"]
                                   for r in results.values()),
                    "failed_step": None,
                    "instances": {str(k): v
                                  for k, v in results.items()},
                }
            else:
                result = run_arm_b(config, broker, order_id)
        if result.get("outcome") == "blocked":
            print(json.dumps(
                {"run_metadata": run_metadata(
                    config, order_id, "blocked")},
                sort_keys=True))
            return result.get("exit_code", 2)
        metadata = run_metadata(
            config, order_id, result["outcome"],
            final_state=result.get("final_state"),
            retries=result.get("retries", 0),
            extra={"instances": result["instances"]}
            if "instances" in result else None)
        print(json.dumps({"run_metadata": metadata}, sort_keys=True))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
