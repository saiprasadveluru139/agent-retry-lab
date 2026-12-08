# agent-retry-lab

> **SYNTHETIC EXPERIMENT — NOT A PRODUCTION SYSTEM.**
> This repository is a lab construct built to measure one failure mechanism. The
> business operation under test is a **synthetic, generic order workflow**. No
> real money moves, no real payment provider is involved, and nothing here
> makes any claim about any production payment system, or about incident rates
> in any production system. Results from this lab describe what happens in
> this rig, under the stated failure injections — nothing more.

## What this lab is for

This lab reproduces a real production failure mode in a controlled, synthetic
setting — it is not a toy demo. The failure mode is a documented
distributed-systems failure mode: an agent orchestrating a multi-step business
operation across distributed services hits a timeout **after** a mutating step
has already committed, cannot tell whether the step succeeded or failed, and
retries — producing a duplicate side effect.

The results this lab produces are meaningful precisely because they measure
that failure mode and the safeguards against it: the duplicate rate when a
timeout follows a commit, and how that rate changes when standard safeguards
(idempotency keys, state validation) and stronger safeguards (durable
execution state, reconciliation, a human-approval gate) are added. The
synthetic workflow exists only to make that mechanism measurable and
reproducible; the claim under test is about the mechanism, not about the
workflow.

This experiment supports a proposed IEEE Spectrum expert-authored feature,
"When AI Agents Retry: The Hidden Reliability Problem in Distributed Systems."
No pitch is sent before measured results exist.

### Differentiation

This is not a repeat of recent adjacent coverage. IEEE Spectrum's "How Quiet
Failures Are Redefining AI Reliability" is about systems that drift silently
while looking healthy — drift and staleness, not duplication. The AWS
Greenlight piece is about proving an action is *allowed* (policy
enforcement). This lab is about an allowed, correct action happening
*twice* because of a timeout — policy enforcement is not execution
semantics. No article in the Week 1 gap analysis covered retries,
duplicate execution, idempotency, timeouts, or transactional integrity as a
measured mechanism.

## Central argument and hypotheses

**Central argument:** An AI agent can make a correct decision, execute it
twice, and still cause a serious business failure.

**Engineering question:** How do we prevent an autonomous agent from creating
duplicate or inconsistent business transactions when the outcome of its
previous action is uncertain?

**H1 (primary, falsifiable):** When an autonomous agent orchestrates a
multi-step business operation across distributed services, a timeout that
occurs after a mutating step has committed causes the agent to retry, and
that retry produces a duplicate business side effect in the baseline design
(no transaction safeguards) at a rate measurably above zero.

**H2 (secondary, falsifiable):** Idempotency keys plus state validation (the
"protected" design) eliminate duplicate side effects in single-agent retry
scenarios, but leave residual inconsistencies in concurrent-action and
stale-state scenarios; only the "stronger" design (durable execution state,
reconciliation, human approval for high-impact actions) eliminates those
residuals.

**What would falsify or weaken the hypotheses:**

- If the baseline design shows **zero duplicate side effects** in the
  timeout-after-commit scenario across the full repetition count, H1 fails.
  That is a STOP condition for the pitch: standard handling would already
  have eliminated the problem in the tested setup.
- If the protected design shows **no measurable improvement** over baseline,
  H2 fails and the article's claim narrows to "the standard safeguards do
  not work here — here is why," which is a different article requiring a
  different pitch.
- If the protected and stronger designs show **no measurable difference** in
  any scenario, the stronger design is unnecessary and the article must say
  so — the honest conclusion would be "idempotency plus state validation is
  sufficient in this setup."
- If results are **not reproducible** (a cell's outcome changes materially on
  a repeat run with the same injection and fresh state), no rate from that
  cell may be quoted; the design must be fixed or the claim dropped.

**What the hypotheses do NOT claim:** They do not claim agents are generally
unreliable, they do not claim production systems fail at any particular rate,
and they do not claim the stronger design is required in all systems. They
claim a specific mechanism (timeout → retry → duplicate) produces a
measurable effect in a stated setup, and that stated safeguards change that
effect by a measured amount.

## The business operation under test

One business operation is one synthetic order, executed in four steps:

1. Create order (state: DRAFT).
2. Reserve stock (state: RESERVED).
3. Charge the customer account in a synthetic ledger (state: CHARGED).
4. Confirm the order and emit one confirmation (state: CONFIRMED).

The business key is the order id; every side effect is attributable to
exactly one order id. The side effects are stock reservation, ledger charge,
and confirmation message. A "duplicate business operation" is any of these
side effects executing **twice** for the same order id where exactly one
execution was intended.

The correct final state is: order CONFIRMED, stock reserved exactly once,
charged exactly once, exactly one confirmation emitted, audit trail complete
and replay-verifiable. Any other terminal condition — charged but not
confirmed, reserved twice, charged twice, confirmed with no charge, or the
order left in a non-terminal state (DRAFT / RESERVED / CHARGED) after the
observation window closes — is an inconsistent state.

The ledger is a synthetic balance table in the experiment database. No real
money moves, no real payment provider is involved, and no claim is made
about any production payment system. The operation is labelled "synthetic
experiment" here and in any article text; it is never presented as a
production deployment. No claim is made about the author's experience with
payment processing. The author's relevant verified experience for this work
is distributed systems, event-driven ingestion, and the agent sandbox.

## Architecture

```
instruction ──> AI agent ──> gateway ──> transaction service ──> database
                  │              │              │                    │
                  │              │              ├─ outbox ──> Kafka ──> consumer
                  │              │              │
                  └──── audit trail (every call, decision, retry, timeout) ────> evaluation
```

Failure injection sits in the gateway (response delay / drop) and in the
harness (process kill, duplicate delivery, second agent, stale-read actor).
The evaluation layer never touches the live system during a run; it reads
state only after the observation window closes.

| Component | Responsibility |
|---|---|
| **AI agent (orchestrator)** | Receives an instruction ("place and fulfil order X"), decides which business action to perform, calls tools through the gateway, observes results, retries on timeout, and decides what to do when an outcome is uncertain. Two arms: Arm A is a deterministic scripted policy (fixed retry behaviour, no LLM); Arm B is a real LLM-driven agent. |
| **Tool / API gateway** | The agent's only path to the services. Validates requests, enforces authentication (one key per agent), applies timeouts, records every call in the audit trail, and (in protected / stronger designs) enforces idempotency. The agent cannot call services directly — enforced by construction. |
| **Transaction service** | Owns the order state machine, the idempotency-key store, the synthetic ledger, and the stock table. Executes steps 1–4. One service (not a microservice fleet) to keep the failure semantics legible. |
| **Event / message processing** | Kafka topic carrying order events (created, reserved, charged, confirmed). The transaction service publishes via an outbox table; a consumer applies downstream effects (e.g. the confirmation emitter). Single-broker Kafka. |
| **Failure injection layer** | Deterministic, seeded fault injection driven by a config file: response drops, response delays, duplicate delivery, process kill, concurrent actors, stale reads. A test harness, not a chaos platform. Every injected fault is recorded with its parameters. |
| **Evaluation layer** | After each run, reads the audit log plus database state, classifies the outcome (correct / duplicate / inconsistent / unresolved), and appends one row to the results table. Includes a replay check: recompute expected final state from the audit trail and compare with actual state. |

**Implementation stack:** transaction service and gateway in Spring Boot
3.3.5 / Java 17; agent (Arm B) and tool broker in Python, reusing the
agent-sandbox broker pattern (token-based auth, per-call audit receipts,
budget caps), with the five-field receipt schema (`ts`, `rid`, `username`,
`action`, `status`) extended with `idempotency_key` and `business_key`;
single-broker Kafka and PostgreSQL via docker-compose; deterministic seeded
failure-injection harness; Python evaluator writing `results.csv`.

## Repository layout

```
agent-retry-lab/
├── README.md              — this file: hypothesis, setup, parameters, scenarios, limitations
├── LICENSE                — MIT License
├── docker-compose.yml     — PostgreSQL and single-broker Kafka for local runs
├── docs/
│   └── REPRODUCIBILITY.md — exact steps to reproduce any quoted number
├── java/                  — transaction service and gateway (Spring Boot 3.3.5 / Java 17)
├── agent/                 — agent arms: Arm A scripted policy, Arm B LLM-driven agent (Python)
├── harness/               — failure-injection harness and experiment runner
├── evaluator/             — evaluator: audit-log replay check and results table writer
├── config/                — run configs (parameters, injection schedule, seeds)
└── results/               — results.csv files, committed per run batch when they exist
```

## Setup

### Prerequisites

- Java 17
- Maven
- Docker (for PostgreSQL and Kafka via docker-compose)
- Python 3.11+
- `GROQ_API_KEY` environment variable — required for **Arm B only**
  (the LLM-driven arm). **Arm A needs no LLM key.**
- `AGENT_KEY` environment variable — required for **both arms**: the gateway
  key the broker sends as `X-Agent-Key`. Lab only: with `LAB_AGENT_KEY`
  unset on the service, any non-empty value is accepted; use the dev value
  from `.env.example` (`retrylab-dev`).
- `POSTGRES_PASSWORD` environment variable — required to run the harness /
  evaluator (the evaluator reads PostgreSQL and the password has no
  default in code). Dev value from `.env.example` (`retrylab-dev-only`),
  matching the compose stack.
  No secrets are committed to this repository; keys are supplied via
  environment variables only.

### Start the services

```bash
docker compose up
```

Note: Docker creates the bind-mounted `audit/` directory as root if it
does not exist yet, and the harness (running as your user) cannot write
run metadata into it. Create it yourself first (`mkdir -p audit`), or
fix ownership afterwards (`sudo chown -R $(whoami) audit`).

### Run one experiment

Set the database password first — the evaluator reads PostgreSQL and the
password has no default in code (it must match the compose stack):

```bash
export POSTGRES_PASSWORD=retrylab-dev-only
python -m harness.run --config config/run.yaml
```

The config file carries the implementation, arm, scenario, seed, timeout,
retry budget, backoff, and observation window for the run. Every run is
logged and counted, including runs where the agent behaves unexpectedly.
Runs are excluded only for infrastructure failure (e.g. the harness itself
crashes), and any exclusion is logged with the reason.

### Reproduce a run

A run is identified by its `run_id` and `seed`. To reproduce a quoted
number, re-run the same config with the same seed and fresh state, then
compare the resulting row in `results.csv` with the quoted row. Full steps:
see [docs/REPRODUCIBILITY.md](docs/REPRODUCIBILITY.md).

## Parameters

| Parameter | Value / rule |
|---|---|
| Implementation | `baseline`, `protected`, or `stronger` |
| Arm | `A` (deterministic scripted policy, no LLM) or `B` (LLM-driven agent) |
| Scenario | 1–6 (see below) |
| Seed | Recorded per run; the same seed set is reused across implementations so each implementation faces the same faults |
| Timeout | Agent timeout, set at build time and recorded per run |
| Retry budget | Starting value 3 attempts (baseline: naive retry up to a fixed maximum with fixed backoff); protected / stronger use a bounded retry budget with backoff and a per-operation timeout budget |
| Backoff | Starting value 500 ms fixed backoff (baseline); exponential backoff in protected / stronger; exact values recorded per run |
| Observation window | Starting value 60 s after injection; state after the window closes is the run's outcome |
| Model (Arm B) | `llama-3.3-70b-versatile` (Groq), pinned |
| Temperature (Arm B) | 0 |

All parameters are recorded per run. The same workload (identical
instruction set, order mix, and failure-injection schedule), the same agent
parameters, and fresh state per run (database reset, or a fresh order id set
with isolated state) apply across all three implementations and both arms,
so runs do not contaminate each other.

## Repetition rule

**Minimum 30 runs per quoted cell.** A cell is one scenario × one
implementation × one arm. No number is quoted in the pitch or article
without N ≥ 30 for its cell. Rationale: 30 is a conventional minimum for
estimating a proportion and for a median to stabilise; and a zero count in
30 runs bounds the true rate (rule of three: 95% upper bound ≈ 10%), so a
"zero duplicates" claim from 30 runs must be stated with that bound, or the
cell must be run longer (e.g. 100 runs, upper bound ≈ 3%).

- **Arm A (scripted policy):** 30 runs per cell, all 18 cells — cheap (no
  LLM calls), establishes the mechanism.
- **Arm B (LLM agent):** 30 runs per cell for scenarios 1–3 (the core
  duplication scenarios) across all three implementations; 10 runs per cell
  initially for scenarios 4–6, expanding to 30 if any duplicate or
  inconsistency appears or if the outcome will be quoted.
- **Reproducibility check:** any cell whose number will be quoted in the
  pitch is re-run once with the same injection and fresh state; a material
  change in outcome invalidates the quoted number and must be investigated
  before the pitch.

Runtime and LLM-call counts are recorded per cell. Arm A is expected to be
fast; Arm B's runtime is dominated by LLM latency and is to be measured,
not assumed.

## The six scenarios

1. **Agent retries an API request** — gateway drops the response to a successful stock reservation; primary metric: duplicate reservations for the same order id.
2. **API times out after the database commit (the canonical case)** — charge commits to the ledger, then the gateway delays the response beyond the agent's timeout; primary metric: duplicate charges for the same order id. This is the headline scenario — the scenario-2 duplicate rate under baseline vs. protected is the result the pitch will lead with.
3. **Duplicate event delivery** — after a successful confirmation, the same Kafka event is redelivered and reprocessed; primary metric: duplicate downstream effects (e.g. a second confirmation emitted).
4. **Two agents act concurrently** — two agent instances receive the same instruction for the same order id at the same time; primary metric: duplicate side effects and conflicting state transitions.
5. **Agent receives stale state** — the agent reads the order state (RESERVED), a second actor then cancels the order, and the agent charges based on its stale read; primary metric: incorrect decisions (charges against a cancelled order) and whether the order ends in a consistent state.
6. **Service fails midway** — the transaction service is killed after step 2 (stock reserved) and before step 3 (charge), then restarted; primary metric: recovery — time from kill to a terminal consistent state, and the count of workflows left unresolved after the observation window.

Each scenario is run against all three implementations unless stated
otherwise. Each run is one order workflow executed end-to-end.

## The three implementations

- **Baseline — "wire the agent straight to the APIs":** no idempotency keys (a retried request is treated as a new request), no state validation (a step executes whenever it is called), naive retry on timeout up to a fixed maximum with fixed backoff.
- **Protected — "the standard distributed-systems answer":** baseline plus idempotency keys (one key per order id + step; a request with an already-seen key returns the stored response without re-executing the side effect), state validation with optimistic versioning (each step checks a precondition against current order state), and bounded retries with backoff and a per-operation timeout budget.
- **Stronger — "what it actually takes":** protected plus durable execution state (workflow state persisted before each step; a recovery worker resumes from the last checkpoint after a crash/restart), periodic reconciliation (a sweep comparing the workflow table against the ledger and stock tables, with compensating actions or human-review flags, all logged), and human approval for high-impact actions (the charge step requires approval; in the experiment the approver is a scripted stand-in that approves after a recorded delay — this simulates the gate and is **not** a real operator study).

## Limitations

Stated honestly and completely. These bound what any result from this lab
may be claimed to show.

1. **Synthetic system, not production.** The order workflow is a lab construct. Results describe what happens in this rig under stated injections — not incident rates in production systems.
2. **Single broker, single node.** Kafka is single-broker; services run on one host via docker-compose. No claims about multi-broker, multi-region, or partition behaviour.
3. **One LLM, one prompt.** Arm B results are conditional on the pinned model, version, and system prompt recorded in the run metadata. A different model or prompt may behave differently.
4. **Agent retry policy is a parameter, not a universal.** The timeout, retry budget, and backoff are set by the experimenter. Real agents in the wild use varied policies; the experiment measures the mechanism under stated parameters.
5. **The stronger design's approval gate is simulated.** A scripted stand-in approves after a recorded delay. No claim is made about real operator behaviour, approval accuracy, or alert fatigue.
6. **Reconciliation is periodic, not continuous.** The stronger design's sweep runs on a schedule (parameter); inconsistencies existing between sweeps are not caught until the next sweep.
7. **The gateway is the only path by construction.** If the agent could bypass the gateway, actions would escape the audit trail. The design enforces single-path access; the article must say so rather than imply it is a property of real deployments.
8. **Latency is measured on local hardware.** Overhead percentages are relative to the baseline on the same machine, not absolute production latencies.
9. **No financial-systems claims.** Nothing in this experiment supports a claim about any real payment, banking, or trading system, and the article must not imply otherwise.
10. **Audit completeness depends on the receipt mechanism.** The evaluation trusts the audit log; if a side effect occurred outside the logged path, it is invisible to the evaluator. The design mitigates this by making the gateway the only path and by cross-checking audit-derived state against database state in the replay check.

## What counts as a result

A result is a completed table: for each scenario × implementation × arm,
the repetition count (N), duplicate count and rate, percentage of runs
reaching the correct final state, median recovery time, unresolved /
inconsistent count, and median / p95 latency. The headline result is the
**scenario-2 duplicate rate under baseline vs. protected (Arm B)**, with N
stated. No single run is a result; no number is quoted without its N, its
injection parameters, and its arm.

Result-table columns (per the design specification):

| Column | Meaning |
|---|---|
| `scenario` | Scenario 1–6 |
| `implementation` | `baseline`, `protected`, or `stronger` |
| `arm` | `A` or `B` |
| `n_runs` | Repetition count (N) for the cell |
| `duplicate_count` | Count of side effects executed more than once for the same order id, per side-effect type (reservation, charge, confirmation) |
| `duplicate_rate` | Duplicate count ÷ attempted operations, per cell — to be measured |
| `correct_final_state_pct` | Share of runs ending in the defined correct final state — to be measured |
| `median_recovery_time_s` | Median time from failure injection to a terminal consistent state; runs that never get there are counted as unresolved, not as a recovery time — to be measured |
| `unresolved_inconsistent_count` | Runs ending in a non-terminal state or a state mismatch after the observation window — to be measured |
| `median_latency_s` / `p95_latency_s` | End-to-end wall-clock per run (agent start → terminal state) and per-step latencies from the audit log; overhead = (protected or stronger median − baseline median) ÷ baseline median — to be measured |

Secondary agent-behaviour observations (retries attempted per run; whether
the agent re-read state before acting; whether it abandoned the workflow)
are recorded from the audit trail per cell.

### Go / no-go criteria for proceeding to pitch preparation

**GO (proceed to pitch preparation) if all of the following hold:**

- Baseline shows a duplicate rate measurably above zero in scenario 2 (and at least one other scenario), with N ≥ 30 per quoted cell, in Arm A and Arm B.
- Protected eliminates (or measurably reduces, with the reduction quantified) duplicates in scenarios 1–3.
- Results reproduce on the repeat run of each quoted cell.
- At least one finding is non-obvious — e.g. protected leaves a residual in scenario 4 or 5, the stronger design's overhead is material, or the LLM agent's retry behaviour differs from the scripted policy in a way that changes the duplicate rate.
- Limitations (above) are documented and the evidence package is complete.

**NO-GO / pivot if any of the following holds:**

- Baseline shows zero duplicates in all scenarios (the Week 1 STOP condition): standard handling already eliminates the problem in this setup. Do not pitch the topic as designed; either redesign the injection to a realistic regime where the mechanism appears (and document why the first regime did not produce it) or drop the topic.
- Protected and stronger show no measurable difference anywhere: the stronger design is unnecessary — the article's claim must narrow to "idempotency plus state validation suffices in this setup," and the pitch angle must change accordingly.
- Results do not reproduce: a quoted cell's outcome changes materially on repeat. Fix the design or drop the number; do not pitch on an unstable result.
- Spectrum publishes a piece on agent retries / duplicate transactions before the pitch goes out: re-run the Week 1 gap check before drafting the pitch.
- The experiment cannot be reproduced from the repo alone (missing steps, undocumented parameters, secrets required): fix the repo; a pitch whose evidence cannot be inspected is not submittable.

## Results status

**No results exist yet.** Nothing in this repository has been run, and no
measurement is claimed anywhere in it. Every metric above is "to be
measured." `results.csv` files are committed per run batch when they exist,
under `results/`. The evidence package the experiment must eventually
produce is: the results table, one diagram of the retry path
(timeout → retry → duplicate), one results chart (duplicate rate by
scenario × implementation), audit-log excerpts showing the agent's actual
decision at the moment of a duplicate, and this public repository with its
README, reproduction steps, parameters, results CSVs, and limitations.

## Repository rules

- Public from the start, so an editor can inspect the evidence.
- No secrets committed (LLM key via environment variable only).
- README states the hypothesis, the setup, how to reproduce a run, and the limitations.
- Results CSVs committed per run batch, as in the ingestion lab.
- The workflow is synthetic and is labelled so everywhere it appears.
