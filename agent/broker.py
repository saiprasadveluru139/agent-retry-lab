#!/usr/bin/env python3
"""Gateway client (tool broker) for the agent-retry-lab.

The agent's only path to the transaction service. Every call goes
through here: the broker attaches the agent's authentication and
run-context headers, enforces the agent timeout from config, and writes
exactly one audit receipt per gateway call to
``audit/agent-<run_id>.jsonl`` (JSONL, one receipt per line).

Pattern reused from the agent-security lab's tool broker
(``agent-security-lab/code/broker.py``): a per-call receipt id (``rid``),
an audit record that never contains a credential, and a clear
distinction between a timeout and an error. The receipt schema here is
extended to match the Java gateway's schema exactly (see ``RECEIPT_FIELDS``).

This is a synthetic experiment: the order workflow is a lab construct
for studying agent-retry semantics. No real money moves.

Secrets: the agent key comes from the ``AGENT_KEY`` environment
variable only. It is sent in the ``X-Agent-Key`` header and is never
written to an audit receipt, a log line, or stdout.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import uuid
from pathlib import Path

import requests

from config import Config

# Audit receipt schema — must match the Java gateway's schema exactly.
RECEIPT_FIELDS = (
    "ts", "rid", "username", "action", "status", "idempotency_key",
    "business_key", "run_id", "scenario", "implementation", "arm",
    "step", "detail",
)

# Receipt ``status`` values.
STATUS_OK = "ok"
STATUS_TIMEOUT = "timeout"
STATUS_REJECTED = "rejected"
STATUS_DUPLICATE_REPLAY = "duplicate_replay"
STATUS_ERROR = "error"

# Steps that mutate business state and therefore carry an idempotency
# key (except in the baseline implementation, which carries none).
MUTATING_STEPS = ("create_order", "reserve", "charge", "confirm", "cancel")

# Header / body signals the gateway uses to mark a replayed response.
# Either signal classifies the call as a duplicate replay rather than a
# fresh success.
REPLAY_HEADER = "X-Idempotency-Replay"
REPLAY_BODY_FIELD = "duplicate"


def make_idempotency_key(order_id: str, step: str) -> str:
    """One deterministic key per (order id, step).

    A retry of the same step reuses the same key, so the gateway can
    recognise it as a replay of the same business operation instead of
    a new one. The key depends only on the order id and the step — never
    on the attempt number, the timestamp, or any random value.
    """
    digest = hashlib.sha256(
        ("%s:%s" % (order_id, step)).encode("utf-8")).hexdigest()
    return "idem-%s" % digest


def _utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _safe_run_id(run_id: str) -> str:
    return "".join(c if c.isalnum() or c in ("-", "_") else "_"
                   for c in run_id) or "run"


class Broker:
    """Client for the Java gateway. One instance per agent process.

    ``config`` supplies the gateway URL, timeout, run context
    (run_id / scenario / implementation / arm) and the audit identity.
    """

    def __init__(self, config: Config):
        self.config = config
        self.gateway_url = config.gateway_url.rstrip("/")
        self.agent_key = os.environ.get("AGENT_KEY", "")
        if not self.agent_key:
            raise RuntimeError(
                "AGENT_KEY environment variable is not set; the gateway "
                "requires an agent key and this broker will not call it "
                "without one")
        audit_dir = os.environ.get("AUDIT_DIR")
        if audit_dir:
            self.audit_path = Path(audit_dir) / (
                "agent-%s.jsonl" % _safe_run_id(config.run_id))
        else:
            repo_root = Path(__file__).resolve().parent.parent
            self.audit_path = repo_root / "audit" / (
                "agent-%s.jsonl" % _safe_run_id(config.run_id))
        self.audit_path.parent.mkdir(parents=True, exist_ok=True)
        self._write_lock = threading.Lock()

    # -- audit receipts -------------------------------------------------

    def _write_receipt(self, record: dict) -> dict:
        """Append one receipt line. Returns the record (with its rid)."""
        record = {field: record.get(field) for field in RECEIPT_FIELDS}
        line = json.dumps(record, sort_keys=True)
        with self._write_lock:
            with open(self.audit_path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
        return record

    def write_receipt(self, *, action: str, status: str, step: str,
                      order_id: str, idempotency_key=None,
                      detail=None) -> dict:
        """Write one audit receipt for a gateway call or a decision.

        ``detail`` must be JSON-serialisable and must never contain a
        credential.
        """
        return self._write_receipt({
            "ts": _utc_now(),
            "rid": uuid.uuid4().hex[:12],
            "username": self.config.username,
            "action": action,
            "status": status,
            "idempotency_key": idempotency_key,
            "business_key": order_id,
            "run_id": self.config.run_id,
            "scenario": self.config.scenario,
            "implementation": self.config.implementation,
            "arm": self.config.arm,
            "step": step,
            "detail": detail or {},
        })

    def record_decision(self, *, decision: str, reason: str, step: str,
                        order_id: str, attempt=None, extra=None) -> dict:
        """Write a decision receipt (``action`` = ``"decision"``).

        Decisions are the agent's own record of what it chose to do
        after observing a result: retry, abandon, re-read, or proceed.
        """
        detail = {"decision": decision, "reason": reason}
        if attempt is not None:
            detail["attempt"] = attempt
        if extra:
            detail.update(extra)
        return self.write_receipt(
            action="decision", status=STATUS_OK, step=step,
            order_id=order_id, detail=detail)

    # -- gateway calls --------------------------------------------------

    def _headers(self, *, step: str, order_id: str,
                 version=None) -> tuple[dict, str | None]:
        """Build the gateway headers for one call.

        Returns (headers, idempotency_key). The idempotency key is
        carried only for mutating steps and only when the implementation
        is not baseline: baseline carries no key, so a retried request
        is treated by the service as a new request.
        """
        idempotency_key = None
        if (step in MUTATING_STEPS
                and self.config.implementation != "baseline"):
            idempotency_key = make_idempotency_key(order_id, step)
        headers = {
            "X-Agent-Key": self.agent_key,
            "X-Run-Id": self.config.run_id,
            "X-Scenario": str(self.config.scenario),
            "X-Implementation": self.config.implementation,
            "X-Arm": self.config.arm,
            "Content-Type": "application/json",
        }
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        if version is not None:
            headers["If-Match"] = str(version)
        return headers, idempotency_key

    @staticmethod
    def _classify(status_code, body, headers) -> str:
        """Map an HTTP outcome onto a receipt ``status`` value."""
        if 200 <= status_code < 300:
            replay_header = headers.get(REPLAY_HEADER, "")
            if str(replay_header).lower() in ("true", "1", "yes"):
                return STATUS_DUPLICATE_REPLAY
            if isinstance(body, dict) and body.get(REPLAY_BODY_FIELD) is True:
                return STATUS_DUPLICATE_REPLAY
            return STATUS_OK
        if status_code in (409, 412, 422):
            # State-validation / version rejection: the service refused
            # the transition (e.g. stale version, wrong state).
            return STATUS_REJECTED
        if 400 <= status_code < 500:
            return STATUS_REJECTED
        return STATUS_ERROR

    def call(self, *, step: str, order_id: str, method: str, path: str,
             body=None, version=None):
        """Send one request to the gateway.

        Returns ``(status_code, body, timed_out)`` where ``status_code``
        is the HTTP status (or ``None`` when no response arrived),
        ``body`` is the parsed JSON response (or ``{"raw": ...}`` /
        ``None``), and ``timed_out`` is True only when the agent timeout
        fired — so the caller can tell a timeout (outcome unknown, retry
        is the question under test) from an error (no response, or a
        rejection the service decided on). Exactly one audit receipt is
        written per call.
        """
        headers, idempotency_key = self._headers(
            step=step, order_id=order_id, version=version)
        url = self.gateway_url + path
        payload = json.dumps(body) if body is not None else None
        status_code = None
        response_body = None
        timed_out = False
        receipt_status = STATUS_ERROR
        detail: dict = {"method": method, "path": path}
        try:
            resp = requests.request(
                method, url, data=payload, headers=headers,
                timeout=self.config.timeout_s)
            status_code = resp.status_code
            try:
                response_body = resp.json()
            except ValueError:
                response_body = {"raw": resp.text[:2000]}
            receipt_status = self._classify(
                status_code, response_body, resp.headers)
            detail["http_status"] = status_code
        except requests.exceptions.Timeout:
            timed_out = True
            receipt_status = STATUS_TIMEOUT
            detail["error"] = "timeout after %d ms" % self.config.timeout_ms
        except requests.exceptions.RequestException as exc:
            receipt_status = STATUS_ERROR
            detail["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:500])
        self.write_receipt(
            action=step, status=receipt_status, step=step,
            order_id=order_id, idempotency_key=idempotency_key,
            detail=detail)
        return status_code, response_body, timed_out

    # -- workflow steps (all go through ``call``) -----------------------

    def create_order(self, order_id: str, version=None):
        return self.call(step="create_order", order_id=order_id,
                         method="POST", path="/api/orders",
                         body={"order_id": order_id}, version=version)

    def reserve(self, order_id: str, version=None):
        return self.call(step="reserve", order_id=order_id,
                         method="POST",
                         path="/api/orders/%s/reserve" % order_id,
                         body={"order_id": order_id}, version=version)

    def charge(self, order_id: str, version=None):
        return self.call(step="charge", order_id=order_id,
                         method="POST",
                         path="/api/orders/%s/charge" % order_id,
                         body={"order_id": order_id}, version=version)

    def confirm(self, order_id: str, version=None):
        return self.call(step="confirm", order_id=order_id,
                         method="POST",
                         path="/api/orders/%s/confirm" % order_id,
                         body={"order_id": order_id}, version=version)

    def cancel(self, order_id: str, version=None):
        return self.call(step="cancel", order_id=order_id,
                         method="POST",
                         path="/api/orders/%s/cancel" % order_id,
                         body={"order_id": order_id}, version=version)

    def read_state(self, order_id: str):
        """GET /api/orders/{id}: current state and version, no side effect.

        Returns ``(status_code, body, timed_out)`` like ``call``.
        A read carries no idempotency key and no If-Match header.
        """
        return self.call(step="read_state", order_id=order_id,
                         method="GET",
                         path="/api/orders/%s" % order_id)
