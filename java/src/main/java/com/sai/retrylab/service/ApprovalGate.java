package com.sai.retrylab.service;

import com.sai.retrylab.config.LabConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Human-approval gate for the charge step (stronger implementation only).
 *
 * <p><b>SCRIPTED STAND-IN APPROVER — SIMULATION, NOT A REAL OPERATOR
 * STUDY.</b> The approver always approves, after a recorded delay
 * ({@code lab.approval-delay-ms}, default 2000 ms). Its measured effect
 * is on workflow timing and on whether the gate blocks an incorrect
 * action — no claim is made about real operator behaviour, approval
 * accuracy, or alert fatigue. Every approval is recorded in the
 * {@code approvals} table with its delay.
 */
@Component
public class ApprovalGate {

    private static final Logger log = LoggerFactory.getLogger(ApprovalGate.class);

    private final JdbcTemplate jdbc;
    private final LabConfig config;

    public ApprovalGate(JdbcTemplate jdbc, LabConfig config) {
        this.jdbc = jdbc;
        this.config = config;
    }

    /** Block the charge step until the stand-in approver approves (always, after the delay). */
    public void approve(String orderId, String step) {
        long delayMs = config.approvalDelayMs();
        jdbc.update("INSERT INTO approvals(order_id, step, status, decided_at, delay_ms) "
                        + "VALUES (?, ?, 'PENDING', NULL, ?)",
                orderId, step, delayMs);
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Approval wait interrupted for order " + orderId, e);
        }
        jdbc.update("UPDATE approvals SET status = 'APPROVED', decided_at = now() "
                        + "WHERE order_id = ? AND step = ? AND status = 'PENDING'",
                orderId, step);
        log.info("Scripted stand-in approver approved {} for order {} after {} ms "
                        + "(simulation, not a real operator)", step, orderId, delayMs);
    }
}
