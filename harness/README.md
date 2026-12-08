# Harness — failure-injection orchestrator

SYNTHETIC EXPERIMENT. The workflow under test is a lab construct for
studying agent-retry semantics. No real money moves, no real payment
provider is involved, and nothing here makes any claim about any
production payment system.

## What this is

The harness runs one experiment cell — one scenario × one
implementation × one arm — for N repetitions (default 30 per quoted
cell, experiment design section 6.3). It is the only component that
touches the live system during a run: it resets state, arms the fault,
launches the agent(s), performs the scenario's mid-run action (second
agent, stale-read actor, service restart, consumer restart), waits out
the observation window, and hands the run to the evaluator.

Runs happen in a Codespace (or any host with Docker + Python 3.11+):
the services run under `docker compose`, the harness and evaluator run
on the host against `http://localhost:8080`.

## Files

| File | What it does |
|---|---|
| `run.py` | The orchestrator (`python -m harness.run`). Loads the config, generates run_ids, resets state, arms injection, launches agent(s), performs scenario mid-run actions, waits the observation window, calls the evaluator, logs every run. |
| `scenarios.py` | One function per scenario (`scenario_1` … `scenario_6`), each declaring its injection, the agent behaviour under test, its primary metric, and what it discriminates. Matches design section 5 exactly. |
| `stale_read_actor.py` | The scripted second actor for scenario 5: polls the order until it is RESERVED, then cancels it, so the agent acts on a stale read. |
| `__init__.py` | Package marker. |

## How to run

```bash
# From the repository root, with services up:
docker compose up -d --build
pip install -r requirements.txt

# One cell, defaults from config/run.yaml (scenario 2, baseline, Arm A):
python -m harness.run --config config/run.yaml

# Overrides (scenario, implementation, arm, seed, repetitions):
python -m harness.run --config config/run.yaml --scenario 2 \
    --implementation protected --arm B --runs 30

# Arm B needs the LLM key in the environment (never in a file):
export OPENAI_API_KEY=...
```

The Java service implementation (baseline / protected / stronger) is
selected by `LAB_IMPLEMENTATION` in the docker-compose environment,
not by the harness. The harness records the implementation it was
told to run against; start the service with the matching value.

Database access for the evaluator needs `POSTGRES_PASSWORD` in the
environment (or `DATABASE_URL`); the dev defaults for the other
values are `localhost:5432`, database `retrylab`, user `retrylab`.
From the repo root: `set -a; source .env; set +a` (`.env` is
gitignored; never commit it).

## Run ids and order ids

A run_id is `<run_id_prefix>-s<scenario>-<implementation>-<arm>-<seed>-<index>`,
e.g. `retrylab-s2-baseline-A-42-001`. The order id for the run IS the
run_id: one order per run, and the business key in every audit receipt
is exactly that run's order. The agent receives it through the
`AGENT_RETRY_ORDER_ID` environment variable; its `create_order` tool
sends it in the request body (see `agent/broker.py`).

## Per-run sequence

1. `POST /api/admin/reset` — fresh state, so runs do not contaminate
   each other.
2. `POST /api/admin/injection` with the scenario's payload and the
   recorded seed (scenarios 1–2 only; 3–6 inject no gateway fault).
   The injection timestamp starts the observation window.
3. Run metadata is written to `audit/meta-<run_id>.json` (injection
   time, agent start, kill/restart times, actor result).
4. Agent launch: `agent/agent.py` as a subprocess, with per-run
   values passed through the `AGENT_RETRY_*` environment overrides
   that `agent/config.py` already supports. Scenario 4 launches two
   instances concurrently for the same order id (usernames
   `agent-1` / `agent-2`). Scenario 5 also launches
   `harness/stale_read_actor.py`.
5. Mid-run actions, while the agent runs:
   - Scenario 3: once the order reaches CONFIRMED, wait
     `after_confirmation_s`, then `docker compose restart
     <consumer_service>` to redeliver the "order confirmed" event.
     Mechanism: consumer restart (the consumer lives inside the
     `retrylab` compose service). The alternative offset-reset
     mechanism is documented in `config/scenarios.yaml` but not
     implemented — the Kafka consumer-group name is owned by the Java
     service and is not published yet.
   - Scenario 6: once the order reaches RESERVED, `docker compose
     restart <transaction_service>`; the kill/restart timestamps are
     recorded in the run metadata and the runs log.
   - If the order never reaches the trigger state inside the window,
     the mid-run action is skipped and the run is still evaluated
     (a run outcome, not an infrastructure failure).
6. The observation window (default 60 s from injection) is waited
   out. An agent still running at window close is terminated; the
   run is evaluated on the state at window close.
7. The evaluator (`evaluator/evaluate.py`) classifies the run, runs
   the replay check, and appends its row to `results/results.csv`.
8. The run is logged to `results/runs-log.jsonl` — including
   infrastructure-failed runs, with the reason.

## Exclusion rule

Runs are excluded ONLY for infrastructure failure (service
unreachable, evaluator cannot read the database, harness crash).
Every exclusion is logged in `runs-log.jsonl` with
`"status": "infra_failed"` and an `exclusion_reason`. A run where the
agent behaves unexpectedly is a completed run and is counted. Never
cherry-pick.

## Config

- `config/run.yaml` — the default run config. Every key is
  documented in comments. It carries the required experiment keys
  (implementation, arm, scenario, seed, timeout_ms, retry_budget,
  backoff_ms, observation_window_s, runs, model, temperature,
  service_base_url, run_id_prefix) plus the keys the agent component
  reads from the same file (`gateway_url`, `username`, `run_id` —
  `gateway_url` must stay identical to `service_base_url`) and
  harness-only keys (paths, compose service names).
- `config/scenarios.yaml` — all six scenarios with injection
  parameters and per-arm repetition counts (Arm B scenarios 4–6
  start at 10 runs, expanding to 30 if any duplicate or
  inconsistency appears, design section 6.3). `--runs` overrides
  everything. `harness/scenarios.py` and `scenarios.yaml` must agree
  on scenario names; the harness refuses to run on a mismatch.

## Interface contracts the harness assumes

- Java API: `POST /api/orders`, `POST /api/orders/{id}/reserve |
  charge | confirm | cancel`, `GET /api/orders/{id}`,
  `POST /api/admin/reset`, `POST /api/admin/injection
  {"step","mode":"drop|delay|none","delay_ms","seed"}`.
  Order status values: `DRAFT`, `RESERVED`, `CHARGED`, `CONFIRMED`,
  `CANCELLED`.
- Agent: `agent/agent.py` reads `config/run.yaml` via
  `agent/config.py` and honours the `AGENT_RETRY_*` environment
  overrides (run id, order id, scenario, implementation, arm, seed,
  username). It writes audit receipts to
  `audit/agent-<run_id>.jsonl` through the broker.
- Audit receipts: `{"ts","rid","username","action","status",
  "idempotency_key","business_key","run_id","scenario",
  "implementation","arm","step","detail"}`; status values
  `ok|timeout|rejected|duplicate_replay|error`.
- No secrets are ever stored in config or code. The LLM key comes
  from `OPENAI_API_KEY`, the database password from
  `POSTGRES_PASSWORD` / `DATABASE_URL`, both via environment only.
