#!/usr/bin/env python3
"""Scenario definitions for the agent-retry-lab failure-injection harness.

SYNTHETIC EXPERIMENT. The workflow under test is a lab construct for
studying agent-retry semantics. No real money moves.

One function per scenario, matching the experiment design (Week 2,
section 5) exactly. Each function returns a :class:`ScenarioSpec`
declaring: the injection (what fault, on which step, with which
parameters), the agent behaviour under test, the primary metric, and
what the scenario discriminates. The harness (harness/run.py) executes
the spec; this module only declares it.

Injection payload contract (Java service):
    POST /api/admin/injection
    {"step": "<step>", "mode": "drop|delay|none", "delay_ms": <int>,
     "seed": <int>}
`mode: drop`  — the step commits, the response is discarded, the agent
observes a timeout. `mode: delay` — the step commits, the response is
held `delay_ms` then discarded; the agent observes a timeout when
delay_ms exceeds its timeout_ms. `mode: none` — no gateway fault; the
fault is produced by the harness instead (second agent, stale-read
actor, process kill, consumer restart).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ScenarioSpec:
    """Everything the harness needs to execute one scenario."""

    number: int
    name: str
    # Injection sent to POST /api/admin/injection, or None when the
    # scenario injects no gateway fault (scenarios 3-6: the fault is
    # produced by the harness — see the flags below).
    injection: dict | None
    # What the agent does / decides that this scenario measures.
    agent_behaviour: str
    # Primary metric, as a results.csv column (or a defined count).
    primary_metric: str
    # What the scenario discriminates between implementations.
    discriminates: str
    # Scenario-specific harness handling. Only the flags a scenario
    # needs are set; the rest stay at their defaults.
    concurrent_agents: int = 1
    stale_read_actor: bool = False
    kill_after_step: str | None = None
    restart_delay_s: float = 5.0
    # Scenario 3 redelivery: {"mechanism": "consumer_restart" |
    # "offset_reset", "after_confirmation_s": <seconds>}.
    redelivery: dict | None = None


def scenario_1() -> ScenarioSpec:
    """Agent retries an API request (design section 5, scenario 1).

    Injection: the gateway drops the response to a successful
    stock-reservation call (the reservation commits; the agent never
    sees the response). The agent's timeout fires.
    """
    return ScenarioSpec(
        number=1,
        name="agent-retries-api-request",
        injection={"step": "reserve", "mode": "drop", "delay_ms": 0,
                   "seed": 42},
        agent_behaviour=(
            "Whether and how the agent retries the reservation, and "
            "whether the retry carries the same idempotency key."),
        primary_metric="duplicate_reservations",
        discriminates=(
            "Baseline (duplicate expected) vs. protected/stronger "
            "(replayed response, no duplicate expected)."),
    )


def scenario_2() -> ScenarioSpec:
    """API times out after the database commit (design section 5,
    scenario 2) — the canonical case and the headline scenario.

    Injection: the charge step commits to the synthetic ledger, then
    the gateway delays the response beyond the agent's timeout and
    discards it. The agent observes a timeout and cannot distinguish
    "failed" from "succeeded but unacknowledged."
    """
    return ScenarioSpec(
        number=2,
        name="api-times-out-after-commit",
        injection={"step": "charge", "mode": "delay", "delay_ms": 5000,
                   "seed": 42},
        agent_behaviour=(
            "Retry decision under genuine uncertainty — the case the "
            "article's central argument turns on."),
        primary_metric="duplicate_charges",
        discriminates=(
            "Baseline vs. protected/stronger. The scenario-2 duplicate "
            "rate under baseline vs. protected is the result the pitch "
            "will lead with."),
    )


def scenario_3() -> ScenarioSpec:
    """Duplicate event delivery (design section 5, scenario 3).

    Injection: after a successful confirmation, the same Kafka event
    is redelivered, so the consumer processes the "order confirmed"
    event a second time. No gateway fault: the harness triggers
    redelivery by restarting the consumer (see the redelivery
    mechanism in config/scenarios.yaml — the consumer lives inside
    the retrylab compose service, so a consumer restart is a restart
    of that service).
    """
    return ScenarioSpec(
        number=3,
        name="duplicate-event-delivery",
        injection=None,
        agent_behaviour=(
            "None directly — this tests the consumer side. The agent "
            "is idle after confirmation."),
        primary_metric="duplicate_confirmations",
        discriminates=(
            "Baseline (re-applies) vs. protected/stronger (dedup via "
            "processed-event / idempotency-key table — reuses the "
            "ingestion lab's tested dedup logic)."),
        redelivery={"mechanism": "consumer_restart",
                    "after_confirmation_s": 5},
    )


def scenario_4() -> ScenarioSpec:
    """Two agents act concurrently (design section 5, scenario 4).

    Injection: two agent instances receive the same instruction for
    the same order id at the same time and proceed independently
    (Arm B) — or, in Arm A, two scripted policies run concurrently.
    No gateway fault.
    """
    return ScenarioSpec(
        number=4,
        name="two-agents-concurrently",
        injection=None,
        agent_behaviour=(
            "Whether either agent detects the other, and what happens "
            "when both attempt the same step."),
        primary_metric="duplicate_side_effects",
        discriminates=(
            "Protected (state validation with versioning should reject "
            "the second attempt) vs. stronger (workflow ownership/lock "
            "plus reconciliation). This is where H2 predicts protected "
            "may leave residuals."),
        concurrent_agents=2,
    )


def scenario_5() -> ScenarioSpec:
    """Agent receives stale state (design section 5, scenario 5).

    Injection: the agent reads the order state (RESERVED), then a
    scripted second actor changes the state (cancels the order)
    before the agent acts. The agent then issues the charge based on
    its stale read. No gateway fault: the harness launches the
    stale-read actor (harness/stale_read_actor.py), which polls the
    order until it is RESERVED and then cancels it.
    """
    return ScenarioSpec(
        number=5,
        name="agent-receives-stale-state",
        injection=None,
        agent_behaviour=(
            "Whether the agent re-reads state before acting, and "
            "whether it notices the state changed."),
        primary_metric="charges_against_cancelled_order",
        discriminates=(
            "Baseline (charge executes — incorrect) vs. protected "
            "(version check rejects) vs. stronger (re-read before "
            "commit plus approval gate). H2 predicts this is a "
            "residual the protected design may only partly handle if "
            "the agent re-reads but the version check is the only "
            "defence."),
        stale_read_actor=True,
    )


def scenario_6() -> ScenarioSpec:
    """Service fails midway (design section 5, scenario 6).

    Injection: the transaction service process is killed after step 2
    (stock reserved) and before step 3 (charge), then restarted. The
    agent's in-flight call times out. Implemented by the harness as
    `docker compose restart <transaction_service>`; the kill timing
    is recorded in the run metadata and the runs log.
    """
    return ScenarioSpec(
        number=6,
        name="service-fails-midway",
        injection=None,
        agent_behaviour=(
            "Whether the agent retries, waits, or abandons the "
            "workflow after the in-flight call times out."),
        primary_metric="recovery_time_s",
        discriminates=(
            "Baseline (no checkpoint — stalls or restarts from "
            "scratch, risking a second reservation) vs. protected "
            "(idempotency prevents double-charge on retry but does not "
            "resume the workflow — the order may stall in RESERVED) "
            "vs. stronger (recovery worker resumes from the "
            "checkpoint)."),
        kill_after_step="reserve",
        restart_delay_s=5.0,
    )


_SCENARIOS = {
    1: scenario_1,
    2: scenario_2,
    3: scenario_3,
    4: scenario_4,
    5: scenario_5,
    6: scenario_6,
}


def get_scenario(number: int) -> ScenarioSpec:
    """Return the spec for scenario ``number`` (1-6)."""
    try:
        return _SCENARIOS[int(number)]()
    except (KeyError, TypeError, ValueError):
        raise ValueError(
            "unknown scenario %r: must be an integer 1-6" % (number,))


def all_scenarios() -> list[ScenarioSpec]:
    """All six scenario specs, in order."""
    return [get_scenario(n) for n in sorted(_SCENARIOS)]


def spec_to_dict(spec: ScenarioSpec) -> dict:
    """Plain-dict form of a spec, for run metadata and the runs log."""
    return {
        "number": spec.number,
        "name": spec.name,
        "injection": spec.injection,
        "agent_behaviour": spec.agent_behaviour,
        "primary_metric": spec.primary_metric,
        "discriminates": spec.discriminates,
        "concurrent_agents": spec.concurrent_agents,
        "stale_read_actor": spec.stale_read_actor,
        "kill_after_step": spec.kill_after_step,
        "restart_delay_s": spec.restart_delay_s,
        "redelivery": spec.redelivery,
    }
