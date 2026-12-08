package com.sai.retrylab.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sai.retrylab.config.LabConfig;
import com.sai.retrylab.domain.OrderNotFoundException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Executes one workflow step inside a single transaction: side effect +
 * state transition + version bump + outbox row + (protected/stronger)
 * idempotency record. A separate bean from {@code OrderService} on
 * purpose: {@code OrderService.executeStep} does the pre-step work
 * (idempotency replay check, state validation, durable checkpoint,
 * approval gate) in its own transactions, and must NOT share a
 * transaction with the step itself — the stronger design's checkpoint
 * has to survive a crash mid-step, which it would not do inside the
 * step's transaction. Self-invocation would bypass Spring's
 * {@code @Transactional} proxy, so the transactional method lives here.
 *
 * <p>The confirmation side effect is NOT recorded here: the consumer
 * writes the confirmation row when it processes the
 * {@code order.confirmed} event (see {@code OrderEventConsumer}).
 */
@Component
public class StepExecutor {

    private final JdbcTemplate jdbc;
    private final LabConfig config;
    private final IdempotencyStore idempotency;
    private final ObjectMapper mapper = new ObjectMapper();

    public StepExecutor(JdbcTemplate jdbc, LabConfig config, IdempotencyStore idempotency) {
        this.jdbc = jdbc;
        this.config = config;
        this.idempotency = idempotency;
    }

    @Transactional
    public Map<String, Object> execute(String orderId, String step, String effectiveKey) {
        Map<String, Object> order = loadOrder(orderId)
                .orElseThrow(() -> new OrderNotFoundException("unknown order: " + orderId));
        String targetState = WorkflowSteps.TARGET_STATE.get(step);
        int newVersion = ((Number) order.get("version")).intValue() + 1;

        String kind = WorkflowSteps.SIDE_EFFECT_KIND.get(step);
        if (kind != null) {
            jdbc.update("INSERT INTO side_effects(order_id, kind, created_at) VALUES (?, ?, now())",
                    orderId, kind);
        }
        // Confirm records no confirmation row here: the consumer writes it
        // when it processes the order.confirmed event.
        if ("charge".equals(step)) {
            // Synthetic ledger only — amounts are synthetic units, no real money.
            jdbc.update("INSERT INTO ledger_entries(order_id, kind, amount, created_at) "
                            + "VALUES (?, 'charge', ?, now())",
                    orderId, config.ledgerChargeAmount());
        }
        jdbc.update("UPDATE orders SET state = ?, version = ?, updated_at = now() WHERE order_id = ?",
                targetState, newVersion, orderId);
        writeOutbox(orderId, WorkflowSteps.EVENT_TYPE.get(step), targetState);

        Map<String, Object> body = view(orderId);
        if (effectiveKey != null) {
            idempotency.store(effectiveKey, orderId, step, toJson(body));
        }
        return body;
    }

    private Optional<Map<String, Object>> loadOrder(String orderId) {
        var rows = jdbc.queryForList(
                "SELECT order_id, state, version FROM orders WHERE order_id = ?", orderId);
        return rows.stream().findFirst();
    }

    private Map<String, Object> view(String orderId) {
        Map<String, Object> row = loadOrder(orderId)
                .orElseThrow(() -> new OrderNotFoundException("unknown order: " + orderId));
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("order_id", orderId);
        body.put("state", row.get("state"));
        body.put("version", row.get("version"));
        body.put("reserved_count", countSideEffects(orderId, "reservation"));
        body.put("charge_count", countSideEffects(orderId, "charge"));
        body.put("confirmation_count", countSideEffects(orderId, "confirmation"));
        body.put("status", "ok");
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
}
