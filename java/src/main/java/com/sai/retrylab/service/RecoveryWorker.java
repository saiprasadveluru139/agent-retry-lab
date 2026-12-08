package com.sai.retrylab.service;

import com.sai.retrylab.config.LabConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * Recovery worker (stronger implementation only). On restart it resumes
 * each incomplete workflow from its last durable checkpoint instead of
 * starting over or stalling:
 *
 * <ul>
 *   <li>Order state already equals the pending step's target state — the
 *       step committed but the completion update was lost in the crash:
 *       mark the step complete, do not re-execute.</li>
 *   <li>Order state equals the pending step's precondition and no side
 *       effect exists for it — the step never committed: execute it
 *       (with a recovery idempotency key) and mark it complete.</li>
 *   <li>Anything else — the checkpoint and the order disagree in a way
 *       recovery cannot resolve safely: log it and leave the workflow
 *       pending for the reconciliation sweep / human review.</li>
 * </ul>
 *
 * <p>Each order is handled independently; a failure on one order never
 * blocks the others. Recovery actions are logged (SLF4J); the workflow
 * table records the resumed state.
 */
@Component
public class RecoveryWorker {

    private static final Logger log = LoggerFactory.getLogger(RecoveryWorker.class);

    private final JdbcTemplate jdbc;
    private final LabConfig config;
    private final OrderService orders;

    public RecoveryWorker(JdbcTemplate jdbc, LabConfig config, OrderService orders) {
        this.jdbc = jdbc;
        this.config = config;
        this.orders = orders;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void recoverOnStartup() {
        if (!config.isStronger()) {
            return;
        }
        List<Map<String, Object>> pending = jdbc.queryForList(
                "SELECT w.order_id, w.pending_step, o.state "
                        + "FROM workflow_state w JOIN orders o ON o.order_id = w.order_id "
                        + "WHERE w.pending_step IS NOT NULL "
                        + "AND o.state NOT IN ('CONFIRMED', 'CANCELLED')");
        if (pending.isEmpty()) {
            log.info("Recovery worker: no incomplete workflows to resume");
            return;
        }
        log.info("Recovery worker: resuming {} incomplete workflow(s)", pending.size());
        for (Map<String, Object> row : pending) {
            recoverOne((String) row.get("order_id"),
                    (String) row.get("pending_step"),
                    (String) row.get("state"));
        }
    }

    private void recoverOne(String orderId, String pendingStep, String currentState) {
        try {
            String targetState = WorkflowSteps.TARGET_STATE.get(pendingStep);
            String requiredState = WorkflowSteps.REQUIRED_STATE.get(pendingStep);
            if (targetState == null || requiredState == null) {
                log.warn("Recovery worker: unknown pending step '{}' for order {}; leaving pending",
                        pendingStep, orderId);
                return;
            }
            if (targetState.equals(currentState)) {
                // Step committed, completion update lost: mark complete, no re-execution.
                orders.markStepComplete(orderId, pendingStep);
                log.info("Recovery worker: order {} already {} — marked step {} complete "
                        + "without re-executing", orderId, currentState, pendingStep);
                return;
            }
            if (!requiredState.equals(currentState)) {
                log.warn("Recovery worker: order {} is {} but pending step {} requires {} — "
                        + "leaving pending for reconciliation / human review",
                        orderId, currentState, pendingStep, requiredState);
                return;
            }
            // Step never committed: execute it, then mark complete.
            // The confirm step's side effect is consumer-applied, so the
            // "already applied" check below does not apply to it.
            String kind = WorkflowSteps.SIDE_EFFECT_KIND.get(pendingStep);
            if (kind != null && hasSideEffect(orderId, kind)) {
                orders.markStepComplete(orderId, pendingStep);
                log.info("Recovery worker: order {} already has a {} side effect — "
                        + "marked step {} complete without re-executing",
                        orderId, kind, pendingStep);
                return;
            }
            orders.executeStep(orderId, pendingStep, "recovery:" + orderId + ":" + pendingStep, null);
            log.info("Recovery worker: resumed order {} at step {} (was {})",
                    orderId, pendingStep, currentState);
        } catch (Exception e) {
            log.error("Recovery worker: failed to resume order {} at step {}; leaving pending",
                    orderId, pendingStep, e);
        }
    }

    private boolean hasSideEffect(String orderId, String kind) {
        Long n = jdbc.queryForObject(
                "SELECT COUNT(*) FROM side_effects WHERE order_id = ? AND kind = ?",
                Long.class, orderId, kind);
        return n != null && n > 0;
    }
}
