# agent-retry-lab — Python agent + tool broker

The Python side of the agent-retry-lab experiment (IEEE Spectrum
expert-author project, "When AI Agents Retry: The Hidden Reliability
Problem in Distributed Systems").

**Synthetic experiment.** The order workflow is a lab construct for
studying agent-retry semantics: create order → reserve stock → charge
a synthetic ledger → confirm. No real money moves, no real payment
provider is involved, and nothing here supports a claim about any
production payment, banking, or trading system.

**Runs happen in Codespace, not in this workspace.** This code was
written here and not run, built, compiled, or tested here. The
dependencies in `requirements.txt` are untested in this workspace.

## Files

| File | What it is |
|---|---|
| `agent.py` | Orchestrator: Arm A (scripted policy) and Arm B (LLM agent). |
| `broker.py` | Gateway client: the agent's only path to the Java service; writes one audit receipt per call. |
| `prompts.py` | Arm B's fixed system prompt + tool JSON schemas. |
| `config.py` | Loads `config/run.yaml` + env overrides; single `get_config()`. |
| `requirements.txt` | `openai`, `requests`, `pyyaml` (untested pins). |

## How to run

From the repository root, with the Java gateway + database running
(see the repo README):

```bash
cd agent
pip install -r requirements.txt
export AGENT_KEY="<agent key for the gateway>"
python3 agent.py
```

The agent prints its full effective config (no secrets) at start, then
one `run_metadata` JSON object per run. Audit receipts land in
`../audit/agent-<run_id>.jsonl` (override with `AUDIT_DIR`).

### Arm A (scripted policy, no LLM)

```bash
export AGENT_KEY="<agent key>"
python3 agent.py            # arm comes from config/run.yaml
```

Arm A runs the fixed workflow create → reserve → charge → confirm. On
timeout (or a transport error, where the outcome is likewise unknown)
it retries the same call up to the retry budget, sleeping `backoff_ms`
between attempts. In `protected`/`stronger` the retry carries the same
deterministic idempotency key (one per order id + step); in `baseline`
it carries no key. A duplicate replay (stored response returned) is
treated as success. A rejection stops the workflow. Scenario 4 runs
two scripted instances concurrently on the same order id; scenario 5
runs the stale-read variant (state read once, acted on without
re-reading); scenario 6 follows the same policy while the harness
kills/restarts the service.

### Arm B (real LLM agent)

```bash
export AGENT_KEY="<agent key>"
export GROQ_API_KEY="<Groq API key>"
python3 agent.py            # arm: B in config/run.yaml
```

Arm B uses Groq Llama 3.3 70B pinned: model id `llama-3.3-70b-versatile`, temperature 0,
the fixed system prompt in `prompts.py`. If `GROQ_API_KEY` is absent,
Arm B exits with `blocked: GROQ_API_KEY not set` and performs no run
— it never fakes a run or a result. Every run's metadata output records
the model id, temperature, and the SHA-256 hash of the system prompt.
Tool calls go through the same broker and the same retry policy as
Arm A; scenario 4 runs two LLM agents concurrently on the same order.

## Configuration

`config/run.yaml` at the repository root (owned by the harness):

| Key | Meaning | Default |
|---|---|---|
| `implementation` | `baseline` \| `protected` \| `stronger` | `baseline` |
| `arm` | `A` \| `B` | `A` |
| `scenario` | 1–6 | `2` |
| `seed` | int, seeds deterministic order ids | `0` |
| `timeout_ms` | agent timeout per call | `2000` |
| `retry_budget` | max attempts per step, **including the first** | `3` |
| `backoff_ms` | fixed backoff between retries | `500` |
| `observation_window_s` | observation window (read by the harness) | `60` |
| `model` | LLM model id | `llama-3.3-70b-versatile` |
| `temperature` | LLM temperature | `0` |
| `runs` | runs per invocation | `1` |
| `run_id` | string, names the audit file and the run | `run-1` |
| `gateway_url` | Java gateway base URL | `http://localhost:8080` |
| `username` | audit identity for this agent | `agent` |

Environment overrides: `GATEWAY_URL`, `AGENT_RETRY_IMPLEMENTATION`,
`AGENT_RETRY_ARM`, `AGENT_RETRY_SCENARIO`, `AGENT_RETRY_SEED`,
`AGENT_RETRY_TIMEOUT_MS`, `AGENT_RETRY_RETRY_BUDGET`,
`AGENT_RETRY_BACKOFF_MS`, `AGENT_RETRY_OBSERVATION_WINDOW_S`,
`AGENT_RETRY_MODEL`, `AGENT_RETRY_TEMPERATURE`, `AGENT_RETRY_RUNS`,
`AGENT_RETRY_RUN_ID`, `AGENT_USERNAME`, `AGENT_RETRY_CONFIG` (config
path), `AUDIT_DIR` (audit output directory). Secrets are env-only:
`AGENT_KEY` (gateway) and `GROQ_API_KEY` (Arm B). Neither is ever
printed or written to an audit receipt.

## Audit receipts

One JSON object per line in `audit/agent-<run_id>.jsonl`, schema
(matching the Java gateway's schema exactly):

```json
{"ts": "...", "rid": "...", "username": "...", "action": "...",
 "status": "ok|timeout|rejected|duplicate_replay|error",
 "idempotency_key": "...", "business_key": "<order_id>",
 "run_id": "...", "scenario": 2, "implementation": "protected",
 "arm": "A", "step": "charge", "detail": {...}}
```

The broker writes one receipt per gateway call (`action` = step name).
The agent writes decision receipts (`action: "decision"`, status `ok`,
detail e.g. `{"decision": "retry", "reason": "timeout", "attempt": 2}`).
Receipts never contain a credential.

Status mapping: 2xx → `ok` (or `duplicate_replay` when the gateway
signals a replay via the `X-Idempotency-Replay` header or a
`"duplicate": true` response field); timeout → `timeout`; 4xx →
`rejected`; 5xx / transport error → `error`. A timeout is reported
distinctly from an error so the evaluator can tell "outcome unknown"
from "the service decided".

## Gateway contract (assumed — must match the Java service)

- `POST /api/orders` — create order, body `{"order_id": ...}`
- `POST /api/orders/{id}/reserve`, `/charge`, `/confirm`, `/cancel`
- `GET /api/orders/{id}` — read state (returns `state`, `version`)
- Headers on every call: `X-Agent-Key`, `Idempotency-Key` (mutating
  steps, non-baseline only), `If-Match` (current version, when known),
  `X-Run-Id`, `X-Scenario`, `X-Implementation`, `X-Arm`
- The agent never calls the service except through this broker.

## What this code does not do

- No results are claimed anywhere in this code. Outcomes are measured
  by the evaluation layer from the audit trail and database state.
- No ACH processing, fraud workflow, or transaction-aggregation claims
  anywhere. The workflow is the synthetic order workflow from the
  experiment design only.
- No secrets are committed or hardcoded. No LLM call is faked.
