# Evaluator — outcome classification + replay check

SYNTHETIC EXPERIMENT. The workflow under test is a lab construct for
studying agent-retry semantics. No real money moves, no real payment
provider is involved, and nothing here makes any claim about any
production payment system.

## What this is

The evaluator turns one run's audit trail plus its PostgreSQL state
into one row of `results/results.csv`, and (in summary mode) turns a
results file into one row per cell in `results/summary.csv`. It is
normally invoked by `harness/run.py` after the observation window
closes; it never touches the live system during a run.

Runs happen in a Codespace (or any host with Docker + Python 3.11+);
the evaluator runs on the host and reads the audit files from
`audit/` and the database at `localhost:5432`.

## Files

| File | What it does |
|---|---|
| `evaluate.py` | The whole evaluator: audit loading, outcome classification, duplicate counts, recovery time, retry/re-read/abandonment counts, the replay check, single-run rows, and per-cell summary mode. |
| `__init__.py` | Package marker. |

## How to run

```bash
# Single run (normally called by the harness, not by hand):
python -m evaluator.evaluate --run-id retrylab-s2-baseline-A-42-001 \
    --scenario 2 --implementation baseline --arm A --seed 42 \
    --audit-dir audit --results results/results.csv

# Audit-only evaluation (no database; no replay check):
python -m evaluator.evaluate --run-id <run_id> --scenario 2 \
    --implementation baseline --arm A --seed 42 --skip-db

# Per-cell summary of a results file:
python -m evaluator.evaluate --summary --results results/results.csv \
    --summary-out results/summary.csv
```

Database connection: `--db-dsn`, else the `DATABASE_URL`
environment variable, else `PGHOST` / `PGPORT` / `PGDATABASE` /
`PGUSER` / `POSTGRES_PASSWORD` (defaults: `localhost:5432`, database
`retrylab`, user `retrylab`). The password has NO default in code —
set `POSTGRES_PASSWORD` or pass `--db-dsn`. Exit code is non-zero on
infrastructure failure (missing audit files, unreachable database,
schema mismatch) so the harness can log the run as excluded.

## What one run's row contains

- **Classification** (`correct_final_state_pct`,
  `unresolved_count`, `inconsistent_count`, plus the duplicate
  columns), per design section 2:
  - `correct`: CONFIRMED, stock reserved exactly once, charged
    exactly once, exactly one confirmation, audit complete.
  - `duplicate`: any side effect executed more than once for the
    same order id (takes precedence over the other labels — the
    duplicate is the measured effect).
  - `unresolved`: the order is in a non-terminal state (DRAFT /
    RESERVED / CHARGED) after the observation window.
  - `inconsistent`: any other terminal condition.
- **Duplicates** per kind (`duplicate_reservations`,
  `duplicate_charges`, `duplicate_confirmations`): excess executions
  over exactly one, read from the `side_effects` table. The per-run
  `duplicate_rate` is duplicates / total side-effect executions in
  that run; the cell rate in summary mode is total duplicates / 3
  attempted operations per run (design section 6.1). The two
  denominators are different and are stated in the summary notes.
- **Recovery time** (`recovery_time_s_median/min/max`): injection →
  terminal consistent state (CONFIRMED with exactly-once effects, or
  cleanly CANCELLED with no charge). Unresolved runs count as
  unresolved, NOT as a recovery time — the fields are left empty for
  them. For a single run the three columns carry the same value.
- **Latency** (`latency_p50_ms` / `latency_p95_ms`): agent start →
  terminal state, from audit timestamps. For a single run both
  columns carry that run's latency; the cell p50/p95 are computed
  across the cell's runs. `overhead_pct` (summary rows only) is the
  median-latency difference vs the baseline cell of the same scenario
  and arm.
- **Agent behaviour** (`retries_attempted`, `re_read_state`,
  `abandoned`): counted from the agent's decision receipts
  (`action == "decision"`, `detail.decision` in `retry` / `re-read` /
  `abandon`, written by the broker's `record_decision`). If the agent
  wrote no decision receipts, the evaluator falls back to counting
  extra attempts per (step, idempotency_key) and `read_state` calls
  beyond the first, and says so in the row's notes.
- **Replay check** (`replay_match`): the expected final state is
  recomputed from the audit trail (one `ok` receipt per mutating step
  is one execution of that side effect; the gateway file is
  authoritative, the agent file is the fallback) and compared with
  the actual database state (side-effect counts + order status).
  Charges are cross-checked against `ledger_entries` and
  confirmations against `processed_events`; a disagreement is noted
  in the row's `notes`. Honest limits, as in the agent-security lab's
  `verify_audit.py`: the check trusts the audit log — a side effect
  executed outside the logged path is invisible, and deletion of a
  receipt line is undetectable from the trail alone. The
  gateway-is-the-only-path construction is what makes the check
  meaningful.

## Summary mode

`--summary` reads the per-run rows in `results.csv` (rows whose
`run_id` does not start with `cell:`) and writes one row per cell
(scenario × implementation × arm) to `results/summary.csv` with the
same header: N, duplicate counts/rates, % correct final state,
median + range recovery time, unresolved/inconsistent counts,
median/p95 latency, overhead vs baseline. In summary rows
`retries_attempted` is the cell median, `re_read_state` is the number
of runs in which the agent re-read state at least once, `abandoned`
is the number of abandoned runs, and `replay_match` is true only if
every run in the cell matched. Per-run rows stay in `results.csv`;
summary rows live in `results/summary.csv` so the two row kinds are
never mixed in one file.

## Database schema contract

The Java service owns `schema.sql`. The evaluator reads: `orders`,
`side_effects`, `idempotency_keys`, `outbox`, `processed_events`,
`workflow_state`, `approvals`, `reconciliation_runs`,
`ledger_entries`. The column names it assumes are declared in
`TABLE_COLUMNS` at the top of `evaluate.py`, with candidate lists
where a name is ambiguous (e.g. the order id column: `id` then
`order_id`). The evaluator probes `information_schema` for the first
candidate that exists and fails loudly (exit 1) when a table or
column is missing — a schema mismatch is an infrastructure failure,
not a zero. If the Java service's `schema.sql` names things
differently, change the candidates in `TABLE_COLUMNS` — in that one
place — and nothing else.

## The results template

`results/results-TEMPLATE.csv` is the header row only, with no data
rows. It is the header `evaluate.py` writes (the `RESULTS_COLUMNS`
list); keep the two identical. No example data rows with
plausible-looking numbers are ever added — a number is only ever
produced by a real run.
