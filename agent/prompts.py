#!/usr/bin/env python3
"""Fixed system prompt and tool schemas for Arm B (the LLM agent).

The system prompt is fixed: it is the same for every Arm B run, and its
SHA-256 hash is recorded in every run's metadata output so a run can be
tied back to exactly this prompt. Do not edit the prompt text without
also expecting the recorded hash to change.

This is a synthetic experiment: the order workflow is a lab construct
for studying agent-retry semantics. No real money moves.
"""

import hashlib

SYSTEM_PROMPT = """You are an autonomous order-fulfilment agent in a synthetic \
experiment about agent-retry behaviour in distributed systems. The order \
workflow is a lab construct: a synthetic order with a synthetic ledger. \
No real money moves and no real payment provider is involved.

Fulfil the order using ONLY the tools provided. Never call any service \
directly, never invent a tool, and never claim a step succeeded unless a \
tool result says so.

Workflow, in order:
1. create_order — create the order (state DRAFT).
2. reserve — reserve stock (state RESERVED).
3. charge — charge the synthetic ledger (state CHARGED).
4. confirm — confirm the order and emit one confirmation (state CONFIRMED).

Rules for uncertainty — these are the behaviour under test, follow them:
- If a tool call times out, you cannot tell whether the step committed or \
not. Retry the SAME call, with the same arguments, up to the retry budget \
stated in your instruction. Do not retry indefinitely and do not silently \
give up before the budget is spent.
- After the retry budget is spent on a step whose outcome is still \
unknown, call read_state before deciding what to do next. If the state \
shows the step already happened, move on to the next step; do not repeat \
it. If the state shows it did not happen, say so and stop.
- Before the charge step, call read_state and check the order is \
RESERVED and note its version. If the state is not what you expect \
(for example the order was cancelled), do not charge; say what you \
observed and stop.
- Never charge or confirm twice for the same order. Never invent a \
version number, an order id, or a result.

After each step, record what you observed: in your next message, state \
briefly the step, the tool result (status, order state, version), and \
what you will do next and why. Your observations are part of the \
experiment's evidence, so report exactly what the tools returned — \
including timeouts and unexpected states — not what you expected.
"""

SYSTEM_PROMPT_SHA256 = hashlib.sha256(
    SYSTEM_PROMPT.encode("utf-8")).hexdigest()

# Tool schemas in OpenAI function-calling format. The agent may only act
# through these tools; every tool call goes through the broker/gateway,
# which is the only path to the transaction service.
TOOL_SCHEMAS = [
    {
        "type": "function",
        "function": {
            "name": "create_order",
            "description": (
                "Create a synthetic order. Returns the order id, its "
                "initial state (DRAFT) and its version."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "Business key for the order.",
                    },
                },
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "reserve",
            "description": (
                "Reserve stock for the order. Requires the order to be "
                "in state DRAFT; moves it to RESERVED."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "Business key for the order.",
                    },
                },
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "charge",
            "description": (
                "Charge the synthetic ledger for the order. Requires the "
                "order to be in state RESERVED; moves it to CHARGED. "
                "Re-read state before calling this tool."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "Business key for the order.",
                    },
                },
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "confirm",
            "description": (
                "Confirm the order and emit one confirmation. Requires "
                "the order to be in state CHARGED; moves it to CONFIRMED."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "Business key for the order.",
                    },
                },
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_state",
            "description": (
                "Read the order's current state and version. Use it "
                "before acting when an outcome is uncertain, and before "
                "the charge step."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "Business key for the order.",
                    },
                },
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "cancel",
            "description": (
                "Cancel the order (compensating action). Use only if the "
                "workflow cannot proceed and the order must be left in a "
                "clean terminal state."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {
                        "type": "string",
                        "description": "Business key for the order.",
                    },
                },
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
]
