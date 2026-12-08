#!/usr/bin/env python3
"""Stale-read actor for scenario 5 (agent receives stale state).

SYNTHETIC EXPERIMENT. The workflow under test is a lab construct for
studying agent-retry semantics. No real money moves.

The actor is the scripted second actor of design section 5, scenario 5:
it polls the order until the agent's reservation lands (state
RESERVED), then cancels the order — so the agent, which read RESERVED
before the cancel, issues its charge based on a stale read.

The harness (harness/run.py) launches this script as a subprocess at
the same time as the agent. The actor exits 0 after a successful
cancel, 1 if the order never reaches the trigger state within the
timeout, and 2 if the cancel itself fails. It prints exactly one JSON
object to stdout describing what it did (for the runs log).

Usage:
    python -m harness.stale_read_actor --base-url http://localhost:8080 \
        --order-id <id> --run-id <run_id> \
        --trigger-status RESERVED --poll-interval-s 0.5 --timeout-s 55
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone

import requests


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="Scenario-5 stale-read actor: cancel the order as "
        "soon as it reaches the trigger state.")
    parser.add_argument("--base-url", required=True,
                        help="Base URL of the Java service/gateway.")
    parser.add_argument("--order-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--trigger-status", default="RESERVED",
                        help="Order status to wait for before cancelling "
                        "(default: %(default)s).")
    parser.add_argument("--poll-interval-s", type=float, default=0.5)
    parser.add_argument("--timeout-s", type=float, default=55.0,
                        help="Give up if the trigger state is not seen "
                        "within this many seconds.")
    args = parser.parse_args(argv)

    started = time.monotonic()
    observed_status = None
    polls = 0
    while time.monotonic() - started < args.timeout_s:
        polls += 1
        try:
            resp = requests.get(
                "%s/api/orders/%s" % (args.base_url, args.order_id),
                timeout=5)
        except requests.RequestException:
            # The service may be briefly unreachable; keep polling.
            time.sleep(args.poll_interval_s)
            continue
        if resp.status_code == 404:
            # The order does not exist yet — the agent has not created it.
            time.sleep(args.poll_interval_s)
            continue
        if resp.status_code != 200:
            time.sleep(args.poll_interval_s)
            continue
        try:
            observed_status = resp.json().get("status")
        except ValueError:
            time.sleep(args.poll_interval_s)
            continue
        if observed_status == args.trigger_status:
            break
        time.sleep(args.poll_interval_s)

    result = {
        "actor": "stale-read",
        "run_id": args.run_id,
        "order_id": args.order_id,
        "trigger_status": args.trigger_status,
        "observed_status": observed_status,
        "polls": polls,
        "ts": utcnow_iso(),
    }
    if observed_status != args.trigger_status:
        result["outcome"] = "trigger_not_seen"
        print(json.dumps(result))
        return 1

    try:
        resp = requests.post(
            "%s/api/orders/%s/cancel" % (args.base_url, args.order_id),
            json={"order_id": args.order_id}, timeout=10)
    except requests.RequestException as exc:
        result["outcome"] = "cancel_request_failed"
        result["error"] = str(exc)
        print(json.dumps(result))
        return 2
    result["outcome"] = ("cancelled" if resp.status_code in (200, 201, 204)
                         else "cancel_rejected")
    result["cancel_status_code"] = resp.status_code
    result["cancel_ts"] = utcnow_iso()
    print(json.dumps(result))
    return 0 if result["outcome"] == "cancelled" else 2


if __name__ == "__main__":
    sys.exit(main())
