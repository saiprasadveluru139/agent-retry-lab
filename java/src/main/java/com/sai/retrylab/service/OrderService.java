package com.sai.retrylab.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sai.retrylab.config.LabConfig;
import com.sai.retrylab.domain.OrderNotFoundException;
import com.sai.retrylab.domain.StateConflictException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Transaction service for the synthetic experiment order workflow:
 * DRAFT -&gt; RESERVED -&gt; CHARGED -&gt; CONFIRMED, plus CANCELLED.
 * Business key = order_id. One deployable; the safeguards differ by
 * implementation (see {@code LabConfig}):
 *
 * <ul>
 *   <li><b>baseline</b> — no idempotency, no state validation. A retried
 *       request is treated as a new request and a step executes whenever
 *       it is called, regardless of current order state. Naive retry is
 *       the agent's job; the service just executes.</li>
 *   <li><b>protected</b> — idempotency-key store (one key per order_id +
 *       step; a repeat key returns the stored response without
 *       re-executing) plus state validation with optimistic versioning
 *       (charge only if RESERVED, confirm only if CHARGED, else 409;
 *       an {@code If-Match} version that does not match the current
 *       version is also 409).</li>
 *   <li><b>stronger</b> — everything in protected, plus a durable
 *       workflow-state table (checkpoint written before each step
 *       executes), the charge-step approval gate (scripted stand-in
 *       approver — simulation, not a real operator study), and the
 *       recovery worker / reconciliation sweep in their own components.</li>
 * </ul>
 *
 * <p>Side effects: stock reservation and ledger charge are recorded
 * synchronously by the service. The ledger is a synthetic balance table
 * in Postgres — <b>no real money moves, no payment provider is
 * involved</b>, amounts are synthetic units. The confirmation side
 * effect is applied by the consumer ({@code OrderEventConsumer}) when it
 * processes the {@code order.confirmed} event, so the confirm response's
 * {@code confirmation_count} reflects confirmations recorded so far
 * (normally 0 at response time, 1 after the consumer processes it
 * inside the observation window); the evaluator reads the final count
 * from {@code side_effects} directly. Every step writes an outbox row;
 * the relay publishes it to Kafka.
 *
 * <p>A step's side effect, state transition, version increment, outbox
 * row and (protected/stronger) idempotency record are written in one
 * transaction by {@code StepExecutor}, so a response dropped after
 * commit (gateway injection) always means the step committed exactly
 * once for that call.
 */
@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final JdbcTemplate jdbc;
    private final LabConfig config;
    private final IdempotencyStore idempotency;
    private final ApprovalGate approvalGate;
    private final StepExecutor stepExecutor;
    private final ObjectMapper mapper = new ObjectMapper();

    public OrderService(JdbcTemplate jdbc, LabConfig config,
                        IdempotencyStore idempotency, ApprovalGate approvalGate,
                        StepExecutor stepExecutor) {
        this.jdbc = jdbc;
        this.config = config;
        this.idempotency = idempotency;
        this.approvalGate = approvalGate;
        this.stepExecutor = stepExecutor;
    }

    /** Result of a step execution: the response body plus whether it was a replay. */
    public record StepResult(Map<String, Object> body, boolean duplicateReplay) {
    }

    // ---- Create / read / cancel -------------------------------------------------

    public Map<String, Object> createOrder(String orderId) {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("order_id is required");
        }
        if (loadOrder(orderId).isPresent()) {
            throw new StateConflictException("order already exists: " + orderId);
        }
        try {
            jdbc.update("INSERT INTO orders(order_id, state, version, created_at, updated_at) "
                            + "VALUES (?, 'DRAFT', 0, now(), now())",
                    orderId);
        } catch (DataAccessException e) {
            throw new StateConflictException("order already exists: " + orderId);
        }
        writeOutbox(orderId, "order.created", "DRAFT");
        if (config.isStronger()) {
            jdbc.update("INSERT INTO workflow_state(order_id, current_step, completed_steps, pending_step, updated_at) "
                            + "VALUES (?, 'create', 'create', 'reserve', now())",
                    orderId);
        }
        return view(orderId);
    }

    public Map<String, Object> view(String orderId) {
        Map<String, Object> row = loadOrder(orderId)
                .orElseThrow(() -> new OrderNotFoundException("unknown order: " + orderId));
        return viewFromRow(row, "ok");
    }

    public Map<String, Object> cancel(String orderId) {
        Map<String, Object> order = loadOrder(orderId)
                .orElseThrow(() -> new OrderNotFoundException("unknown order: " + orderId));
        String currentState = (String) order.get("state");
        if (!config.isBaseline()
                && ("CONFIRMED".equals(currentState) || "CANCELLED".equals(currentState))) {
            throw new StateConflictException(
                    "cannot cancel order " + orderId + " in state " + currentState);
        }
        if ("CANCELLED".equals(currentState)) {
            return view(orderId);
        }
        int newVersion = ((Number) order.get("version")).intValue() + 1;
        jdbc.update("UPDATE orders SET state = 'CANCELLED', version = ?, updated_at = now() "
                        + "WHERE order_id = ?",
                newVersion, orderId);
        if (config.isStronger()) {
            jdbc.update("UPDATE workflow_state SET pending_step = NULL, updated_at = now() "
                            + "WHERE order_id = ?",
                    orderId);
        }
        return view(orderId);
    }

    /** Wipe all experiment state for a fresh run (admin / test-only endpoint). */
    public void resetAll() {
        jdbc.execute("TRUNCATE orders, side_effects, idempotency_keys, outbox, processed_events, "
                + "workflow_state, approvals, reconciliation_runs, ledger_entries "
                + "RESTART IDENTITY CASCADE");
        log.info("Experiment state reset (all tables truncated)");
    }

    // ---- Step execution ---------------------------------------------------------

    public StepResult executeStep(String orderId, String step,
                                  String idempotencyKey, Integer expectedVersion) {
        if (!WorkflowSteps.TARGET_STATE.containsKey(step)) {
            throw new IllegalArgumentException("unknown step: " + step);
        }
        Map<String, Object> order = loadOrder(orderId)
                .orElseThrow(() -> new OrderNotFoundException("unknown order: " + orderId));
        String currentState = (String) order.get("state");
        int currentVersion = ((Number) order.get("version")).intValue();

        if (config.isBaseline()) {
            // Baseline: no idempotency, no state validation — execute unconditionally.
            // No idempotency key: StepExecutor skips the idempotency record
            // when the key is null (see StepExecutor.execute).
            return new StepResult(stepExecutor.execute(orderId, step, null), false);
        }

        // Protected / stronger.
        // The agent/gateway generates one key per (order_id, step); if the
        // caller sends none, the gateway-derived key order_id:step is used
        // so a retry still replays instead of re-executing.
        String effectiveKey = (idempotencyKey != null && !idempotencyKey.isBlank())
                ? idempotencyKey : orderId + ":" + step;
        Optional<String> stored = idempotency.find(effectiveKey);
        if (stored.isPresent()) {
            Map<String, Object> body = parseStored(stored.get());
            body.put("status", "duplicate_replay");
            // Signal the broker's replay classifier (agent/broker.py
            // checks body field "duplicate" is True, or header
            // X-Idempotency-Replay) so the replay is receipted as
            // duplicate_replay rather than ok.
            body.put("duplicate", Boolean.TRUE);
            return new StepResult(body, true);
        }
        if (expectedVersion != null && expectedVersion != currentVersion) {
            throw new StateConflictException("version mismatch for order " + orderId
                    + ": expected " + expectedVersion + " but current is " + currentVersion);
        }
        String required = WorkflowSteps.REQUIRED_STATE.get(step);
        if (!required.equals(currentState)) {
            throw new StateConflictException("cannot " + step + " order " + orderId
                    + " in state " + currentState + " (requires " + required + ")");
        }
        if (config.isStronger()) {
            // Durable checkpoint BEFORE the step executes, so a crash
            // mid-step leaves pending_step set for the recovery worker.
            checkpoint(orderId, step);
            if ("charge".equals(step)) {
                approvalGate.approve(orderId, step);
            }
        }
        // One transaction (StepExecutor): side effect + state transition +
        // version bump + outbox row + idempotency record.
        Map<String, Object> body = stepExecutor.execute(orderId, step, effectiveKey);
        if (config.isStronger()) {
            markStepComplete(orderId, step);
        }
        return new StepResult(body, false);
    }

    // ---- Stronger: durable workflow state (used by RecoveryWorker too) ----------

    /** Checkpoint before a step executes: current + pending step persisted. */
    public void checkpoint(String orderId, String step) {
        jdbc.update("INSERT INTO workflow_state(order_id, current_step, completed_steps, pending_step, updated_at) "
                        + "VALUES (?, ?, '', ?, now()) "
                        + "ON CONFLICT (order_id) DO UPDATE SET "
                        + "current_step = EXCLUDED.current_step, "
                        + "pending_step = EXCLUDED.pending_step, updated_at = now()",
                orderId, step, step);
    }

    /** Mark a step completed and advance the pending step (or clear it when done). */
    public void markStepComplete(String orderId, String step) {
        var rows = jdbc.queryForList(
                "SELECT completed_steps FROM workflow_state WHERE order_id = ?", orderId);
        if (rows.isEmpty()) {
            jdbc.update("INSERT INTO workflow_state(order_id, current_step, completed_steps, pending_step, updated_at) "
                            + "VALUES (?, ?, ?, ?, now())",
                    orderId, step, step, WorkflowSteps.NEXT_STEP.get(step));
            return;
        }
        String completed = (String) rows.get(0).get("completed_steps");
        String updated = (completed == null || completed.isBlank()) ? step : completed + "," + step;
        jdbc.update("UPDATE workflow_state SET current_step = ?, completed_steps = ?, "
                        + "pending_step = ?, updated_at = now() WHERE order_id = ?",
                step, updated, WorkflowSteps.NEXT_STEP.get(step), orderId);
    }

    // ---- Reads / helpers ----------------------------------------------------------

    private Optional<Map<String, Object>> loadOrder(String orderId) {
        var rows = jdbc.queryForList(
                "SELECT order_id, state, version FROM orders WHERE order_id = ?", orderId);
        return rows.stream().findFirst();
    }

    private Map<String, Object> viewFromRow(Map<String, Object> row, String status) {
        String orderId = (String) row.get("order_id");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("order_id", orderId);
        body.put("state", row.get("state"));
        body.put("version", row.get("version"));
        body.put("reserved_count", countSideEffects(orderId, "reservation"));
        body.put("charge_count", countSideEffects(orderId, "charge"));
        body.put("confirmation_count", countSideEffects(orderId, "confirmation"));
        body.put("status", status);
        return body;
    }

    private int countSideEffects(String orderId, String kind) {
        Long n = jdbc.queryForObject(
                "SELECT COUNT(*) FROM side_effects WHERE order_id = ? AND kind = ?",
                Long.class, orderId, kind);
        return n == null ? 0 : n.intValue();
    }

    private void writeOutbox(String orderId, String eventType, String state) {
        // Deterministic event id per (order, event type): a redelivery
        // carries the same id, so the consumer's dedup can recognise it.
        String eventId = orderId + ":" + eventType;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("event_id", eventId);
        payload.put("order_id", orderId);
        payload.put("event_type", eventType);
        payload.put("state", state);
        payload.put("ts", System.currentTimeMillis());
        jdbc.update("INSERT INTO outbox(order_id, event_type, payload, published_at) "
                        + "VALUES (?, ?, ?, NULL)",
                orderId, eventType, toJson(payload));
    }

    private String toJson(Map<String, Object> body) {
        try {
            return mapper.writeValueAsString(body);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialise response", e);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> parseStored(String json) {
        try {
            return new LinkedHashMap<>(mapper.readValue(json, Map.class));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to parse stored idempotency response", e);
        }
    }
}
