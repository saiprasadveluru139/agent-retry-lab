"""Evaluator for the agent-retry-lab.

SYNTHETIC EXPERIMENT: the workflow under test is a lab construct for
studying agent-retry semantics. No real money moves.

Evaluate one run with:
    python -m evaluator.evaluate --run-id <run_id> --scenario 2 \\
        --implementation baseline --arm A --seed 42
Summarise a results file per cell with:
    python -m evaluator.evaluate --summary --results results/results.csv
See evaluator/README.md.
"""
