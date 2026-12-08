# Reproducibility

Every number quoted from this experiment must be reproducible from this
repository alone. This document states the exact steps. No results exist
yet; every metric is "to be measured" until a run batch produces it.

## What identifies a quoted number

A quoted number is identified by four things, all of which must be stated
alongside it:

1. **Config** — the run config file (under `config/`) that sets the
   implementation (`baseline`, `protected`, or `stronger`), the arm
   (`A` or `B`), the scenario (1–6), the timeout, the retry budget, the
   backoff, and the observation window.
2. **Seed** — the seed recorded for the run. The same seed set is reused
   across implementations so each implementation faces the same injected
   faults.
3. **`run_id`** — the identifier of the run batch, recorded in the run log
   and in the results file.
4. **Results file** — the `results.csv` under `results/` produced by that
   run batch (committed per run batch when it exists), containing the row
   for the quoted cell: scenario × implementation × arm, with N, duplicate
   count and rate, correct-final-state percentage, median recovery time,
   unresolved / inconsistent count, and median / p95 latency.

No number is quoted without its N, its injection parameters, and its arm.
No single run is a result.

## Steps to reproduce a quoted number

1. Check out the repository at the commit recorded with the run batch.
2. Start the services:
   ```bash
   docker compose up
   ```
3. If the cell is an Arm B cell, set the LLM key (Arm A needs no key):
   ```bash
   export OPENAI_API_KEY=<your key>
   ```
   The key is supplied via environment variable only and is never committed.
4. Re-run the exact config with the exact seed and fresh state:
   ```bash
   python -m harness.run --config config/run.yaml
   ```
   Use the config file named in the run batch, with its recorded seed and
   `run_id`. Fresh state per run is required: reset the database (or use a
   fresh order id set with isolated state) before each run, so runs do not
   contaminate each other.
5. Run the evaluator over the new run's audit log and database state and
   compare the resulting row in `results.csv` with the quoted row for the
   same scenario × implementation × arm.
6. For any cell whose number will be quoted, perform the reproducibility
   check: re-run the cell once with the same injection and fresh state. A
   material change in outcome invalidates the quoted number (see below).

The repetition rule: minimum 30 runs per quoted cell (Arm A: 30 runs per
cell, all 18 cells; Arm B: 30 runs per cell for scenarios 1–3, 10 runs per
cell initially for scenarios 4–6, expanding to 30 if any duplicate or
inconsistency appears or if the outcome will be quoted).

## If a number does not reproduce

**Investigate; do not quote it.**

- A material change in a quoted cell's outcome on a repeat run with the
  same injection and fresh state invalidates the quoted number. Do not
  pitch, publish, or cite it.
- Investigate before re-quoting: check whether the config, seed, model
  version, system prompt, injection parameters, or state reset differed
  between the two runs; check whether the failure injection fired as
  specified; check the audit log and the replay check (recomputed expected
  final state vs. actual state) for a side effect outside the logged path.
- If the cause is found and fixed, re-run the full cell (minimum 30 runs)
  and the reproducibility check, and quote only the new, reproduced number
  with its new `run_id`.
- If the cause cannot be found, or the outcome remains unstable across
  repeats, fix the design or drop the claim. An unstable result is not
  submittable as evidence, and the go / no-go criteria in the README treat
  non-reproducibility as a NO-GO.
- Record the investigation and its outcome in the run log; do not silently
  discard a non-reproducing run. Every run is logged and counted, including
  runs where the agent behaves unexpectedly. Runs are excluded only for
  infrastructure failure (e.g. the harness itself crashes), and any
  exclusion is logged with the reason.
