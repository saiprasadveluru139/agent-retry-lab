#!/usr/bin/env python3
"""Evaluator for the agent-retry-lab.

SYNTHETIC EXPERIMENT. The workflow under test is a lab construct for
studying agent-retry semantics. No real money moves.

For one run it reads the audit trail
(audit/gateway-<run_id>.jsonl + audit/agent-<run_id>.jsonl, plus the
run metadata in audit/meta-<run_id>.json written by the harness) and
the PostgreSQL state, then:

  * classifies the outcome as correct / duplicate / inconsistent /
    unresolved, per the experiment design (section 2):
      - correct: CONFIRMED, stock reserved exactly once, charged
        exactly once, exactly one confirmation, audit complete;
      - duplicate: any side effect executed more than once for the
        same order id;
      - inconsistent: any other terminal condition (charged but not
        confirmed, reserved twice, confirmed with no charge, ...);
      - unresolved: the order is left in a non-terminal state
        (DRAFT / RESERVED / CHARGED) after the observation window;
  * counts duplicates per side-effect kind
    (reservation / charge / confirmation);
  * computes recovery time (injection -> terminal consistent state;
    unresolved runs count as unresolved, NOT as a recovery time);
  * counts retries, re-reads, and abandonments from the audit trail;
  * runs the REPLAY CHECK (recompute expected final state from the
    audit trail and compare with actual DB state; record replay_match
    true/false) — the audit-verification pattern reused from the
    ingestion lab and the agent-security lab's verify_audit.py;
  * emits one row for results.csv.

Summary mode (--summary) aggregates per cell (scenario x
implementation x arm): N, duplicate counts/rates, % correct final
state, median + range recovery time, unresolved/inconsistent counts,
median/p95 latency, overhead vs baseline. Latency comes from audit
timestamps (agent start -> terminal state).

Usage (single run; normally invoked by harness/run.py):
    python -m evaluator.evaluate --run-id <run_id> --scenario 2 \\
        --implementation baseline --arm A --seed 42 \\
        --audit-dir audit --results results/results.csv

Usage (cell summary):
    python -m evaluator.evaluate --summary --results results/results.csv \\
        --summary-out results/summary.csv

Database connection: --db-dsn, or the DATABASE_URL environment
variable, or PGHOST / PGPORT / PGDATABASE / PGUSER / POSTGRES_PASSWORD
(defaults: localhost:5432, database retrylab, user retrylab; the
password has NO default in code — set POSTGRES_PASSWORD or --db-dsn).
Exit code is non-zero on infrastructure failure (missing audit files,
unreachable database, schema mismatch) so the harness can log the run
as excluded.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

# One row per run (single-run mode) and one row per cell (summary
# mode) share this header. results/results-TEMPLATE.csv carries the
# same header with no data rows.
RESULTS_COLUMNS = [
    "run_id", "scenario", "implementation", "arm", "seed", "n",
    "duplicate_reservations", "duplicate_charges",
    "duplicate_confirmations", "duplicate_rate",
    "correct_final_state_pct",
    "recovery_time_s_median", "recovery_time_s_min",
    "recovery_time_s_max",
    "unresolved_count", "inconsistent_count",
    "latency_p50_ms", "latency_p95_ms", "overhead_pct",
    "retries_attempted", "re_read_state", "abandoned",
    "replay_match", "notes",
]

# Audit receipt fields (shared contract with the gateway and the agent
# broker). Status values: ok | timeout | rejected | duplicate_replay |
# error.
RECEIPT_FIELDS = ("ts", "rid", "username", "action", "status",
                  "idempotency_key", "business_key", "run_id",
                  "scenario", "implementation", "arm", "step", "detail")

# Mutating workflow steps and the side-effect kind each produces.
MUTATING_STEPS = ("reserve", "charge", "confirm")
STEP_TO_KIND = {"reserve": "reservation", "charge": "charge",
                "confirm": "confirmation"}
TERMINAL_STATUSES = ("CONFIRMED", "CANCELLED")
NON_TERMINAL_STATUSES = ("DRAFT", "RESERVED", "CHARGED")

# --------------------------------------------------------------------------
# Database schema contract.
#
# The Java service owns schema.sql; the evaluator reads the tables it
# defines: orders, side_effects, idempotency_keys, outbox,
# processed_events, workflow_state, approvals, reconciliation_runs,
# ledger_entries. The column names below are the evaluator's ASSUMED
# contract — they must be reconciled with the Java service's schema.sql
# when it lands. Where a name is genuinely ambiguous (the order id
# column), the evaluator probes information_schema for the first
# candidate that exists and fails loudly if none exists, rather than
# guessing silently. Change the candidates here — in this one place —
# if schema.sql names things differently.
# --------------------------------------------------------------------------
TABLE_COLUMNS = {
    # table: {logical column: [candidate physical names, in order]}
    "orders": {
        "id": ["id", "order_id"],
        "status": ["status", "state"],
        "updated_at": ["updated_at", "updatedAt"],
    },
    "side_effects": {
        "order_id": ["order_id", "orderId"],
        "kind": ["kind", "type", "side_effect_type"],
    },
    "ledger_entries": {
        "order_id": ["order_id", "orderId"],
        "kind": ["kind", "type", "entry_type"],
    },
    "processed_events": {
        # Only order_id is read (row count per order). The table has no
        # event_type column in schema.sql; do not require one here.
        "order_id": ["order_id", "orderId"],
    },
    "idempotency_keys": {
        "order_id": ["order_id", "orderId"],
    },
    "outbox": {
        # Only order_id is read (row count per order). Publication is
        # marked by published_at (NULL until published) in schema.sql;
        # there is no boolean published column, so do not require one.
        "order_id": ["order_id", "orderId"],
    },
    "workflow_state": {
        # Only order_id is read (row count per order). The table has no
        # status/state column in schema.sql; do not require one here.
        "order_id": ["order_id", "orderId"],
        "current_step": ["current_step", "currentStep"],
    },
    "approvals": {
        "order_id": ["order_id", "orderId"],
        "status": ["status", "state"],
    },
    "reconciliation_runs": {
        "mismatches_found": ["mismatches_found", "mismatchesFound"],
    },
}


class InfraError(Exception):
    """Infrastructure failure: the run cannot be evaluated."""


# --------------------------------------------------------------------------
# Timestamps and percentiles
# --------------------------------------------------------------------------
def parse_ts(value):
    """Parse an audit timestamp to epoch seconds (float).

    Accepts ISO-8601 strings (with Z or an offset, as the broker
    writes) and numeric epoch seconds or milliseconds.
    Returns None when the value cannot be parsed.
    """
    if value is None:
        return None
    if isinstance(value, (int, float)):
        # Epoch milliseconds are > 1e12; epoch seconds are ~1.7e9.
        return float(value) / 1000.0 if value > 1e12 else float(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return float(text) / 1000.0 if float(text) > 1e12 \
                else float(text)
        except ValueError:
            pass
        try:
            parsed = datetime.fromisoformat(
                text.replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except ValueError:
            return None
    return None


def percentile(values, pct):
    """Nearest-rank percentile (no numpy dependency) — same definition
    as the ingestion lab's run_scenarios.py. Returns None for empty."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100.0 * len(ordered)))
    return ordered[rank - 1]


def median(values):
    """Median (average of the two middle values for even N)."""
    if not values:
        return None
    ordered = sorted(values)
    n = len(ordered)
    mid = n // 2
    if n % 2:
        return float(ordered[mid])
    return (ordered[mid - 1] + ordered[mid]) / 2.0


# --------------------------------------------------------------------------
# Audit trail
# --------------------------------------------------------------------------
def read_jsonl(path: Path) -> list[dict]:
    """Read one JSONL audit file. Raises InfraError if it is missing
    or a line is not a JSON object (a corrupt audit trail cannot be
    evaluated — fail loudly, as verify_audit.py does)."""
    if not path.exists():
        raise InfraError("audit file not found: %s" % path)
    records = []
    with open(path, "r", encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except ValueError:
                raise InfraError(
                    "%s line %d: not valid JSON" % (path, lineno))
            if not isinstance(record, dict):
                raise InfraError(
                    "%s line %d: not a JSON object" % (path, lineno))
            records.append(record)
    return records


def load_audit(audit_dir: Path, run_id: str):
    """Load both audit files plus the harness run metadata (if it
    exists). Records are filtered to this run_id and sorted by ts.

    The gateway file is the service's view of executed side effects
    and is authoritative for the replay check; the agent file is the
    agent's view (calls, timeouts, decisions). The gateway file may
    be absent for a run in which the agent never reached the service
    — that is a run outcome, not an infra failure — but at least one
    of the two files must exist.
    """
    gateway_path = audit_dir / ("gateway-%s.jsonl" % run_id)
    agent_path = audit_dir / ("agent-%s.jsonl" % run_id)
    meta_path = audit_dir / ("meta-%s.json" % run_id)
    if not gateway_path.exists() and not agent_path.exists():
        raise InfraError(
            "no audit files for run %s in %s" % (run_id, audit_dir))
    gateway = read_jsonl(gateway_path) if gateway_path.exists() else []
    agent = read_jsonl(agent_path) if agent_path.exists() else []
    meta = {}
    if meta_path.exists():
        try:
            with open(meta_path, "r", encoding="utf-8") as fh:
                meta = json.load(fh)
        except (ValueError, OSError):
            meta = {}
    for records in (gateway, agent):
        records[:] = [r for r in records
                      if r.get("run_id") in (None, run_id)]
        records.sort(key=lambda r: parse_ts(r.get("ts")) or 0.0)
    return gateway, agent, meta


def check_receipt_schema(records, source: str) -> list[str]:
    """Every receipt must carry the shared-contract fields. Returns
    failure strings (empty when the file is schema-clean)."""
    failures = []
    for i, record in enumerate(records, 1):
        missing = [f for f in RECEIPT_FIELDS if f not in record]
        if missing:
            failures.append("%s record %d: missing field(s) %s"
                            % (source, i, ", ".join(missing)))
    return failures


def decision_counts(agent_records):
    """Retries, re-reads, abandonments from the agent's decision
    receipts (action == "decision", detail.decision in
    retry / re-read / abandon — written by the broker's
    record_decision, per agent/broker.py).

    Fallbacks, used only when the agent wrote no decision receipts:
    retries = extra attempts beyond the first for the same
    (step, idempotency_key); re-reads = read_state calls beyond the
    first. The fallback is recorded in the notes so a reader can see
    which counting rule produced the numbers.
    """
    decisions = [r for r in agent_records
                 if r.get("action") == "decision"
                 and isinstance(r.get("detail"), dict)]
    retries = sum(1 for r in decisions
                  if r["detail"].get("decision") == "retry")
    re_reads = sum(1 for r in decisions
                   if r["detail"].get("decision") == "re-read")
    abandoned = 1 if any(r["detail"].get("decision") == "abandon"
                         for r in decisions) else 0
    method = "decision_receipts"
    if not decisions:
        method = "fallback_call_counting"
        attempts: dict[tuple, int] = defaultdict(int)
        for r in agent_records:
            if r.get("action") == "decision":
                continue
            step = r.get("step")
            if step in MUTATING_STEPS:
                attempts[(step, r.get("idempotency_key"))] += 1
        retries = sum(max(0, count - 1) for count in attempts.values())
        reads = sum(1 for r in agent_records
                    if r.get("step") == "read_state")
        re_reads = max(0, reads - 1)
        abandoned = 0
    return {"retries": retries, "re_reads": re_reads,
            "abandoned": abandoned, "method": method}


# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------
def build_dsn(dsn_arg):
    """Connection string: --db-dsn wins, else DATABASE_URL, else the
    PG* environment variables. The password has no default in code."""
    if dsn_arg:
        return dsn_arg
    if os.environ.get("DATABASE_URL"):
        return os.environ["DATABASE_URL"]
    parts = {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": os.environ.get("PGPORT", "5432"),
        "dbname": os.environ.get("PGDATABASE", "retrylab"),
        "user": os.environ.get("PGUSER", "retrylab"),
    }
    if os.environ.get("POSTGRES_PASSWORD"):
        parts["password"] = os.environ["POSTGRES_PASSWORD"]
    return " ".join("%s=%s" % item for item in parts.items())


def resolve_columns(conn, table: str) -> dict:
    """Map each logical column of ``table`` to the physical column
    that exists, probing information_schema. Raises InfraError when
    the table is missing or no candidate exists for a column — a
    schema mismatch is an infrastructure failure, not a zero."""
    import psycopg
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = %s", (table,))
        existing = {row[0] for row in cur.fetchall()}
    if not existing:
        raise InfraError(
            "table %s does not exist in the database — check the Java "
            "service's schema.sql" % table)
    resolved = {}
    for logical, candidates in TABLE_COLUMNS[table].items():
        for candidate in candidates:
            if candidate in existing:
                resolved[logical] = candidate
                break
        else:
            raise InfraError(
                "table %s has none of the expected columns %s for %r "
                "— reconcile TABLE_COLUMNS in evaluator/evaluate.py "
                "with the Java service's schema.sql"
                % (table, candidates, logical))
    return resolved


def read_db_state(conn, order_id: str) -> dict:
    """Read the Postgres state for one order. Returns a dict with the
    order status, per-kind side-effect counts, and diagnostics from
    the other tables (idempotency keys, outbox, processed events,
    workflow state, approvals, reconciliation runs)."""
    state: dict = {"order_status": None, "order_updated_at": None,
                   "side_effects": {}, "ledger_charges": None,
                   "confirmations_processed": None,
                   "diagnostics": {}}
    orders = resolve_columns(conn, "orders")
    with conn.cursor() as cur:
        cur.execute(
            'SELECT "%s", "%s" FROM orders WHERE "%s" = %%s'
            % (orders["status"], orders["updated_at"], orders["id"]),
            (order_id,))
        row = cur.fetchone()
        if row is None:
            raise InfraError(
                "order %s not found in the orders table" % order_id)
        state["order_status"] = row[0]
        state["order_updated_at"] = row[1]

    effects = resolve_columns(conn, "side_effects")
    with conn.cursor() as cur:
        cur.execute(
            'SELECT "%s", COUNT(*) FROM side_effects WHERE "%s" = %%s '
            'GROUP BY "%s"'
            % (effects["kind"], effects["order_id"], effects["kind"]),
            (order_id,))
        state["side_effects"] = {kind: count
                                 for kind, count in cur.fetchall()}

    # Cross-checks against independent tables. A disagreement is
    # recorded in diagnostics (and surfaced in the row's notes); the
    # side_effects table stays the source of truth for duplicates.
    try:
        ledger = resolve_columns(conn, "ledger_entries")
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*) FROM ledger_entries WHERE "%s" = %%s'
                % ledger["order_id"], (order_id,))
            state["ledger_charges"] = cur.fetchone()[0]
    except InfraError as exc:
        state["diagnostics"]["ledger_entries"] = str(exc)
    try:
        processed = resolve_columns(conn, "processed_events")
        with conn.cursor() as cur:
            cur.execute(
                'SELECT COUNT(*) FROM processed_events WHERE "%s" = %%s'
                % processed["order_id"], (order_id,))
            state["confirmations_processed"] = cur.fetchone()[0]
    except InfraError as exc:
        state["diagnostics"]["processed_events"] = str(exc)
    for table in ("idempotency_keys", "outbox", "workflow_state",
                  "approvals"):
        try:
            cols = resolve_columns(conn, table)
            with conn.cursor() as cur:
                cur.execute(
                    'SELECT COUNT(*) FROM %s WHERE "%s" = %%s'
                    % (table, cols["order_id"]), (order_id,))
                state["diagnostics"]["%s_rows" % table] = \
                    cur.fetchone()[0]
        except InfraError as exc:
            state["diagnostics"][table] = str(exc)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM reconciliation_runs")
            state["diagnostics"]["reconciliation_runs_total"] = \
                cur.fetchone()[0]
    except Exception as exc:  # table may not exist in baseline
        state["diagnostics"]["reconciliation_runs"] = str(exc)
    return state


# --------------------------------------------------------------------------
# Replay check
# --------------------------------------------------------------------------
def replay_expected(gateway_records, agent_records):
    """Recompute the expected final state from the audit trail.

    The gateway file is authoritative for executed side effects: one
    `ok` receipt per mutating step is one execution of that side
    effect. When the gateway file is empty (the agent never reached
    the service), the agent file is used instead. The expected order
    status follows the furthest step with an `ok` receipt
    (create -> DRAFT, reserve -> RESERVED, charge -> CHARGED,
    confirm -> CONFIRMED; a cancel `ok` overrides to CANCELLED).

    Honest limits (same as verify_audit.py): the check trusts the
    audit log. A side effect executed outside the logged path is
    invisible here, and deletion of a receipt line is undetectable
    from the trail alone. The gateway-is-the-only-path construction
    (design section 8, limitation 10) is what makes the check
    meaningful.
    """
    source = gateway_records if gateway_records else agent_records
    expected_counts = {kind: 0 for kind in STEP_TO_KIND.values()}
    furthest = None
    step_order = {"create_order": 0, "reserve": 1, "charge": 2,
                  "confirm": 3}
    for record in source:
        step = record.get("step")
        if record.get("status") != "ok":
            continue
        if step in STEP_TO_KIND:
            expected_counts[STEP_TO_KIND[step]] += 1
        if step in step_order and (furthest is None
                                   or step_order[step]
                                   > step_order[furthest]):
            furthest = step
        if step == "cancel":
            furthest = "cancel"
    status = {None: None, "create_order": "DRAFT", "reserve": "RESERVED",
              "charge": "CHARGED", "confirm": "CONFIRMED",
              "cancel": "CANCELLED"}[furthest]
    return expected_counts, status


# --------------------------------------------------------------------------
# Single-run evaluation
# --------------------------------------------------------------------------
def terminal_ts(records, final_status):
    """Timestamp of the receipt that reached the terminal state, or
    None when no such receipt exists. CONFIRMED -> last confirm `ok`;
    CANCELLED -> last cancel `ok`."""
    step = {"CONFIRMED": "confirm", "CANCELLED": "cancel"}.get(
        final_status)
    if step is None:
        return None
    times = [parse_ts(r.get("ts")) for r in records
             if r.get("step") == step and r.get("status") == "ok"]
    times = [t for t in times if t is not None]
    return max(times) if times else None


def evaluate_run(run_id, scenario, implementation, arm, seed,
                 audit_dir, observation_window_s, dsn, skip_db):
    """Evaluate one run. Returns (row dict, human-readable summary)."""
    gateway, agent, meta = load_audit(audit_dir, run_id)
    notes: list[str] = []
    schema_failures = check_receipt_schema(gateway, "gateway") + \
        check_receipt_schema(agent, "agent")
    if schema_failures:
        notes.append("audit schema failures: %s"
                     % "; ".join(schema_failures[:3]))

    all_records = gateway + agent
    all_records.sort(key=lambda r: parse_ts(r.get("ts")) or 0.0)

    # --- timing -------------------------------------------------------
    agent_start = parse_ts(meta.get("agent_start_ts"))
    if agent_start is None:
        first = [parse_ts(r.get("ts")) for r in all_records]
        first = [t for t in first if t is not None]
        agent_start = min(first) if first else None
    injection_ts = parse_ts(meta.get("injection_ts"))
    window_end = None
    if agent_start is not None:
        window_end = agent_start + float(observation_window_s)
    if injection_ts is not None:
        window_end = injection_ts + float(observation_window_s)

    counts = decision_counts(agent)
    if counts["method"] == "fallback_call_counting":
        notes.append("no decision receipts in agent audit; retries / "
                     "re-reads counted from call receipts")

    # --- database state ----------------------------------------------
    db_state = None
    if not skip_db:
        import psycopg
        try:
            with psycopg.connect(dsn, connect_timeout=10) as conn:
                db_state = read_db_state(conn, run_id)
        except InfraError:
            raise
        except Exception as exc:
            raise InfraError("database read failed: %s" % exc)
    if db_state is None:
        notes.append("db skipped: classification from audit only")

    # --- duplicate counts --------------------------------------------
    if db_state is not None:
        effects = db_state["side_effects"]
        reservations = effects.get("reservation", 0)
        charges = effects.get("charge", 0)
        confirmations = effects.get("confirmation", 0)
        order_status = db_state["order_status"]
    else:
        expected, _ = replay_expected(gateway, agent)
        reservations = expected["reservation"]
        charges = expected["charge"]
        confirmations = expected["confirmation"]
        order_status = replay_expected(gateway, agent)[1]
    dup_res = max(0, reservations - 1) if reservations else 0
    dup_chg = max(0, charges - 1) if charges else 0
    dup_cfm = max(0, confirmations - 1) if confirmations else 0
    total_dup = dup_res + dup_chg + dup_cfm
    total_executions = reservations + charges + confirmations
    duplicate_rate = (total_dup / total_executions
                      if total_executions else 0.0)

    # --- audit completeness ------------------------------------------
    ok_steps = {r.get("step") for r in all_records
                if r.get("status") == "ok"}
    audit_complete = {"create_order", "reserve", "charge",
                      "confirm"} <= ok_steps
    if not audit_complete:
        notes.append("audit incomplete: ok steps seen: %s"
                     % sorted(ok_steps))

    # --- replay check -------------------------------------------------
    replay_match = None
    if db_state is not None:
        expected_counts, expected_status = replay_expected(
            gateway, agent)
        actual_counts = {
            "reservation": reservations,
            "charge": charges,
            "confirmation": confirmations,
        }
        replay_match = (expected_counts == actual_counts
                        and expected_status == order_status)
        if not replay_match:
            notes.append(
                "replay mismatch: audit recomputes %s / %s but DB has "
                "%s / %s" % (expected_counts, expected_status,
                             actual_counts, order_status))
        # Cross-checks against independent tables.
        if db_state["ledger_charges"] is not None and \
                db_state["ledger_charges"] != charges:
            notes.append(
                "ledger_entries count (%s) disagrees with "
                "side_effects charges (%s)"
                % (db_state["ledger_charges"], charges))
        if db_state["confirmations_processed"] is not None and \
                db_state["confirmations_processed"] != confirmations:
            notes.append(
                "processed_events count (%s) disagrees with "
                "side_effects confirmations (%s)"
                % (db_state["confirmations_processed"], confirmations))

    # --- classification ----------------------------------------------
    is_correct = (order_status == "CONFIRMED" and reservations == 1
                  and charges == 1 and confirmations == 1
                  and audit_complete)
    if total_dup > 0:
        outcome = "duplicate"
    elif order_status in NON_TERMINAL_STATUSES or order_status is None:
        outcome = "unresolved"
    elif is_correct:
        outcome = "correct"
    else:
        outcome = "inconsistent"
    if outcome == "duplicate":
        notes.append("duplicate side effect(s): reservation x%d, "
                     "charge x%d, confirmation x%d"
                     % (reservations, charges, confirmations))

    # --- recovery time and latency ------------------------------------
    # Terminal consistent state: the run's final state is terminal AND
    # correct (CONFIRMED with exactly-once effects) or cleanly
    # CANCELLED with compensation (no charge executed). Recovery time
    # is injection -> that moment. Unresolved runs count as
    # unresolved, NOT as a recovery time.
    terminal_consistent = (
        (order_status == "CONFIRMED" and is_correct)
        or (order_status == "CANCELLED" and charges == 0))
    term_ts = terminal_ts(all_records, order_status) \
        if order_status in TERMINAL_STATUSES else None
    if term_ts is None and order_status in TERMINAL_STATUSES \
            and db_state is not None and db_state["order_updated_at"]:
        updated = db_state["order_updated_at"]
        term_ts = updated.timestamp() if hasattr(updated, "timestamp") \
            else parse_ts(updated)
    recovery_time_s = None
    if terminal_consistent and injection_ts is not None \
            and term_ts is not None:
        recovery_time_s = term_ts - injection_ts
    latency_ms = None
    if agent_start is not None:
        end_ts = term_ts if term_ts is not None else window_end
        if end_ts is not None:
            latency_ms = (end_ts - agent_start) * 1000.0

    row = {
        "run_id": run_id,
        "scenario": scenario,
        "implementation": implementation,
        "arm": arm,
        "seed": seed,
        "n": 1,
        "duplicate_reservations": dup_res,
        "duplicate_charges": dup_chg,
        "duplicate_confirmations": dup_cfm,
        "duplicate_rate": round(duplicate_rate, 4),
        "correct_final_state_pct": 100.0 if is_correct else 0.0,
        "recovery_time_s_median": (round(recovery_time_s, 3)
                                   if recovery_time_s is not None
                                   else ""),
        "recovery_time_s_min": (round(recovery_time_s, 3)
                                if recovery_time_s is not None else ""),
        "recovery_time_s_max": (round(recovery_time_s, 3)
                                if recovery_time_s is not None else ""),
        "unresolved_count": 1 if outcome == "unresolved" else 0,
        "inconsistent_count": 1 if outcome == "inconsistent" else 0,
        "latency_p50_ms": (round(latency_ms, 1)
                           if latency_ms is not None else ""),
        "latency_p95_ms": (round(latency_ms, 1)
                           if latency_ms is not None else ""),
        "overhead_pct": "",
        "retries_attempted": counts["retries"],
        "re_read_state": counts["re_reads"],
        "abandoned": counts["abandoned"],
        "replay_match": ("" if replay_match is None
                         else str(replay_match).lower()),
        "notes": "; ".join(notes),
    }
    summary = ("run %s: outcome=%s status=%s duplicates=%d "
               "(res %d / chg %d / cfm %d) correct=%s replay_match=%s "
               "recovery_time_s=%s latency_ms=%s"
               % (run_id, outcome, order_status, total_dup, dup_res,
                  dup_chg, dup_cfm, is_correct, replay_match,
                  recovery_time_s, latency_ms))
    return row, summary


def append_row(results_path: Path, row: dict) -> None:
    """Append one row to results.csv, writing the header first when
    the file does not exist yet."""
    results_path.parent.mkdir(parents=True, exist_ok=True)
    exists = results_path.exists() and results_path.stat().st_size > 0
    with open(results_path, "a", newline="",
              encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=RESULTS_COLUMNS)
        if not exists:
            writer.writeheader()
        writer.writerow({col: row.get(col, "") for col in RESULTS_COLUMNS})


# --------------------------------------------------------------------------
# Summary mode
# --------------------------------------------------------------------------
def summarize(results_path: Path, summary_path: Path) -> list[dict]:
    """Aggregate per-run rows in results.csv into one row per cell
    (scenario x implementation x arm) and write them to summary_path
    with the same header. Per-run rows have run_id values that do not
    start with "cell:"; summary rows are identified by run_id
    "cell:s<scenario>-<impl>-<arm>". Overhead is the median-latency
    difference vs the baseline cell of the same scenario and arm."""
    if not results_path.exists():
        raise InfraError("results file not found: %s" % results_path)
    with open(results_path, "r", newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        rows = [r for r in reader
                if r.get("run_id") and not r["run_id"].startswith("cell:")]
    cells: dict[tuple, list[dict]] = defaultdict(list)
    for row in rows:
        cells[(row["scenario"], row["implementation"],
               row["arm"])].append(row)

    def num(row, col):
        value = row.get(col)
        if value in (None, ""):
            return None
        try:
            return float(value)
        except ValueError:
            return None

    baseline_median_latency: dict[tuple, float] = {}
    for (scenario, implementation, arm), cell_rows in cells.items():
        if implementation != "baseline":
            continue
        latencies = [n for n in (num(r, "latency_p50_ms")
                                 for r in cell_rows) if n is not None]
        if latencies:
            baseline_median_latency[(scenario, arm)] = \
                median(latencies)

    summary_rows = []
    for (scenario, implementation, arm), cell_rows in sorted(cells.items()):
        n = len(cell_rows)
        dup_res = sum(int(r["duplicate_reservations"] or 0)
                      for r in cell_rows)
        dup_chg = sum(int(r["duplicate_charges"] or 0)
                      for r in cell_rows)
        dup_cfm = sum(int(r["duplicate_confirmations"] or 0)
                      for r in cell_rows)
        total_dup = dup_res + dup_chg + dup_cfm
        # Cell duplicate rate (design section 6.1: rate = duplicates /
        # attempted operations). Attempted operations per run are the
        # three intended side effects (reserve, charge, confirm), so
        # the cell denominator is 3 * n. The per-run rate in
        # results.csv uses that run's actual executions instead; the
        # two denominators are stated here so the numbers are not
        # mistaken for each other.
        executions = 3 * n
        duplicate_rate = total_dup / executions if executions else 0.0
        correct_pct = (sum(float(r["correct_final_state_pct"] or 0)
                           for r in cell_rows) / n) if n else 0.0
        recovery = [num(r, "recovery_time_s_median") for r in cell_rows]
        recovery = [v for v in recovery if v is not None]
        latencies = [num(r, "latency_p50_ms") for r in cell_rows]
        latencies = [v for v in latencies if v is not None]
        retries = [int(r["retries_attempted"] or 0) for r in cell_rows]
        re_read_runs = sum(1 for r in cell_rows
                           if int(r["re_read_state"] or 0) > 0)
        abandoned_runs = sum(int(r["abandoned"] or 0) for r in cell_rows)
        replay_all = all((r.get("replay_match") or "").lower() == "true"
                         for r in cell_rows)
        overhead = ""
        base = baseline_median_latency.get((scenario, arm))
        med_lat = median(latencies)
        if implementation != "baseline" and base and med_lat:
            overhead = round((med_lat - base) / base * 100.0, 1)
        summary_rows.append({
            "run_id": "cell:s%s-%s-%s" % (scenario, implementation, arm),
            "scenario": scenario,
            "implementation": implementation,
            "arm": arm,
            "seed": "",
            "n": n,
            "duplicate_reservations": dup_res,
            "duplicate_charges": dup_chg,
            "duplicate_confirmations": dup_cfm,
            "duplicate_rate": round(duplicate_rate, 4),
            "correct_final_state_pct": round(correct_pct, 1),
            "recovery_time_s_median": (round(median(recovery), 3)
                                       if recovery else ""),
            "recovery_time_s_min": (round(min(recovery), 3)
                                    if recovery else ""),
            "recovery_time_s_max": (round(max(recovery), 3)
                                    if recovery else ""),
            "unresolved_count": sum(int(r["unresolved_count"] or 0)
                                    for r in cell_rows),
            "inconsistent_count": sum(int(r["inconsistent_count"] or 0)
                                      for r in cell_rows),
            "latency_p50_ms": (round(med_lat, 1)
                               if med_lat is not None else ""),
            "latency_p95_ms": (round(percentile(latencies, 95), 1)
                               if latencies else ""),
            "overhead_pct": overhead,
            "retries_attempted": (round(median(retries), 1)
                                  if retries else ""),
            "re_read_state": re_read_runs,
            "abandoned": abandoned_runs,
            "replay_match": str(replay_all).lower(),
            "notes": ("cell summary over %d run(s); duplicate_rate = "
                      "total duplicates / 3 attempted operations per "
                      "run; retries_attempted is the cell median; "
                      "re_read_state is the number of runs in which "
                      "the agent re-read state at least once"
                      % n),
        })
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    with open(summary_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=RESULTS_COLUMNS)
        writer.writeheader()
        for row in summary_rows:
            writer.writerow({c: row.get(c, "")
                             for c in RESULTS_COLUMNS})
    return summary_rows


# --------------------------------------------------------------------------
def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Evaluate one agent-retry-lab run, or summarise "
        "results.csv per cell.")
    parser.add_argument("--run-id", help="Run to evaluate.")
    parser.add_argument("--scenario", type=int, default=None)
    parser.add_argument("--implementation", default=None)
    parser.add_argument("--arm", default=None)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--audit-dir", default="audit",
                        help="Directory holding the audit JSONL files.")
    parser.add_argument("--results", default="results/results.csv",
                        help="results.csv to append the row to.")
    parser.add_argument("--observation-window-s", type=float, default=60)
    parser.add_argument("--db-dsn", default=None,
                        help="Postgres DSN (default: DATABASE_URL or "
                        "PG* env vars).")
    parser.add_argument("--skip-db", action="store_true",
                        help="Evaluate from the audit trail only "
                        "(no replay check against the database).")
    parser.add_argument("--summary", action="store_true",
                        help="Aggregate --results per cell instead of "
                        "evaluating one run.")
    parser.add_argument("--summary-out",
                        default="results/summary.csv",
                        help="Where --summary writes (default: "
                        "%(default)s).")
    args = parser.parse_args(argv)

    try:
        if args.summary:
            rows = summarize(Path(args.results), Path(args.summary_out))
            print("wrote %d cell summar%s to %s"
                  % (len(rows), "y" if len(rows) == 1 else "ies",
                     args.summary_out))
            for row in rows:
                print("  %(run_id)s n=%(n)s dup=%(duplicate_reservations)s/"
                      "%(duplicate_charges)s/%(duplicate_confirmations)s "
                      "correct=%(correct_final_state_pct)s%% "
                      "unresolved=%(unresolved_count)s"
                      % row)
            return 0
        for required in ("run_id", "scenario", "implementation",
                         "arm", "seed"):
            if getattr(args, required) is None:
                parser.error("--%s is required (unless --summary)"
                             % required.replace("_", "-"))
        row, summary = evaluate_run(
            args.run_id, args.scenario, args.implementation, args.arm,
            args.seed, Path(args.audit_dir),
            args.observation_window_s, build_dsn(args.db_dsn),
            args.skip_db)
        append_row(Path(args.results), row)
        print(summary)
        print("row appended to %s" % args.results)
        return 0
    except InfraError as exc:
        print("EVALUATION FAILED (infra): %s" % exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
