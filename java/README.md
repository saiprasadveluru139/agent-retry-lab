# agent-retry-lab — Java service (gateway + transaction service)

> **SYNTHETIC EXPERIMENT — NOT A PRODUCTION SYSTEM.**
> The business operation is a synthetic, generic order workflow used to
> measure agent-retry / duplicate-execution semantics. No real money
> moves, no real payment provider is involved, and nothing here makes
> any claim about any production payment system. No ACH processing,
> fraud workflow, or transaction-aggregation claims anywhere.

## What this is

One Spring Boot 3.3.5 / Java 17 deployable containing:

- **Gateway** (`gateway/GatewayFilter`) — the agent's only path to the
  service. Auth via `X-Agent-Key`, per-call audit receipts, and the
  failure-injection hooks (drop / delay a response after the step has
  committed).
- **Transaction service** (`service/OrderService`) — the order state
  machine DRAFT → RESERVED → CHARGED → CONFIRMED (plus CANCELLED),
  stock reservation, a synthetic ledger charge (a balance table in
  Postgres; amounts are synthetic units), confirmation emission via the
  outbox, and the idempotency-key store.
- **Outbox + Kafka publisher** (`outbox/OutboxRelay`) and a **consumer**
  (`consumer/OrderEventConsumer`) that applies downstream effects — it
  is the confirmation emitter — with processed-events dedup (reusing
  the topic-1 ingestion lab's dedup logic, persisted in Postgres).

The safeguard design is selected by config, not by code change:
`LAB_IMPLEMENTATION=baseline | protected | stronger`.

| Implementation | Behaviour |
|---|---|
| `baseline` | No idempotency, no state validation. A retried request is treated as a new request; a step executes whenever it is called. Naive retry is the agent's job. |
| `protected` | Idempotency-key store (one key per order_id + step; a repeat key returns the stored response with `"status":"duplicate_replay"` without re-executing) + state validation with optimistic versioning (charge only if RESERVED, confirm only if CHARGED, else 409; an `If-Match` version that does not match is also 409). |
| `stronger` | Protected + durable workflow-state table (checkpoint before each step), a recovery worker that resumes from the last checkpoint on restart, a periodic reconciliation sweep (workflow table vs. ledger / side-effect tables; mismatches → compensating action or flag, all logged), and a human-approval gate on the charge step. The approver is a **scripted stand-in that approves after a recorded delay — a simulation, NOT a real operator study**. |

## Run

```bash
# From the repo root: start Postgres + single-broker Kafka
docker compose up -d --build

# Or run the service directly (needs Postgres + Kafka running):
cd java
LAB_IMPLEMENTATION=protected \
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5432/retrylab \
SPRING_DATASOURCE_USERNAME=retrylab \
SPRING_DATASOURCE_PASSWORD=retrylab \
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
AUDIT_DIR=./audit \
mvn spring-boot:run
```

Service: http://localhost:8080. Environment variables:

| Variable | Default | Meaning |
|---|---|---|
| `LAB_IMPLEMENTATION` | `baseline` | `baseline` \| `protected` \| `stronger` |
| `SPRING_DATASOURCE_URL` / `_USERNAME` / `_PASSWORD` | `jdbc:postgresql://localhost:5432/retrylab` / `retrylab` / `retrylab` | Postgres datasource |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka bootstrap servers |
| `AUDIT_DIR` | `./audit` | Gateway audit receipts (`gateway-<run_id>.jsonl`) |
| `LAB_AGENT_KEY` | *(empty)* | Expected `X-Agent-Key`; empty means any non-empty key is accepted (lab only) |
| `LAB_CONSUMER_GROUP` | `retry-lab-consumer` | Kafka consumer group |

No secrets are stored in code or config.

## HTTP API (verbatim — other components depend on this)

Headers on all business calls: `X-Agent-Key`, `Idempotency-Key`
(protected/stronger), `If-Match: <version>` (protected/stronger).
Run context headers, recorded in the audit receipt:
`X-Run-Id`, `X-Scenario`, `X-Implementation`, `X-Arm`.

- `POST /api/orders {"order_id": "..."}` → 201
  `{"order_id","state":"DRAFT","version":0, ...}`
- `POST /api/orders/{id}/reserve | /charge | /confirm` → 200
  `{"order_id","state","version","reserved_count","charge_count","confirmation_count","status"}`;
  409 on a state violation; a duplicate `Idempotency-Key` returns the
  stored response with `"status":"duplicate_replay"`.
- `GET /api/orders/{id}` → order state + version + side-effect counts.
- `POST /api/orders/{id}/cancel` → state `CANCELLED`.
- `POST /api/admin/reset` → wipe all experiment state for a fresh run
  (test-only). Injection arming is *not* cleared by reset — arm
  injection after resetting.
- `POST /api/admin/injection {"step":"reserve|charge|confirm","mode":"drop|delay|none","delay_ms":N,"seed":N}`
  → arms fault injection for the next calls to that step.
  `GET /api/admin/injection` returns the current config.

Notes on the contract:

- The confirmation side effect is applied **asynchronously by the
  consumer** when it processes the `order.confirmed` event, so
  `confirmation_count` in the confirm response reflects confirmations
  recorded so far (normally 0 at response time, 1 after the consumer
  processes it inside the observation window). The evaluator reads the
  final count from `side_effects` directly.
- A step's side effect, state transition, version bump, outbox row and
  idempotency record are written in one transaction, so a response
  dropped after commit always means the step committed exactly once
  for that call.
- Fault injection discards the response **after** the step commits
  (`delay` holds it for `delay_ms` first, so the agent's own timeout
  fires first). The client receives an empty response and no business
  result; the audit receipt records the call as `timeout`.
- While a step is armed, the fault applies to every call to that step;
  the harness arms/disarms around the targeted call, so this is
  deterministic. The `seed` is recorded with the config (and in the
  audit detail) for reproducibility; it does not randomise which calls
  are faulted.

## Database

`src/main/resources/schema.sql` (created on startup if missing) holds
the tables the evaluator reads directly: `orders`, `side_effects`
(a duplicate is count > 1 for `(order_id, kind)`), `idempotency_keys`,
`outbox`, `processed_events`, `workflow_state`, `approvals`,
`reconciliation_runs`, `ledger_entries` (synthetic units only). The
"stock table" is the reservation rows in `side_effects`; there is no
separate stock table.

## Audit

One JSONL receipt per gateway call at
`<AUDIT_DIR>/gateway-<run_id>.jsonl`:
`{"ts","rid","username","action","status","idempotency_key","business_key","run_id","scenario","implementation","arm","step","detail"}`.
Status values: `ok | timeout | rejected | duplicate_replay | error`.
The agent key value is never written to the audit log.

## Status

**This service is untested here.** The code was written only — it was
not built, compiled, or run in this workspace. Runs happen in
Codespace (`docker compose up` from the repo root, then the harness).
