package com.sai.retrylab.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Lab configuration, read from {@code application.yml} / environment.
 * The safeguard design is selected by env {@code LAB_IMPLEMENTATION}
 * (baseline | protected | stronger) — one deployable, implementation
 * selected by config. No secrets live here; the datasource password,
 * Kafka bootstrap servers and the agent key all come from the
 * environment (see {@code application.yml}).
 */
@Component
public class LabConfig {

    public enum Implementation {
        BASELINE, PROTECTED, STRONGER
    }

    private final Implementation implementation;
    private final String topic;
    private final String consumerGroup;
    private final String auditDir;
    private final String agentKey;
    private final long approvalDelayMs;
    private final long reconciliationIntervalMs;
    private final int ledgerChargeAmount;

    public LabConfig(
            @Value("${lab.implementation:baseline}") String implementation,
            @Value("${lab.topic:orders.events}") String topic,
            @Value("${lab.consumer-group:retry-lab-consumer}") String consumerGroup,
            @Value("${lab.audit-dir:./audit}") String auditDir,
            @Value("${lab.agent-key:}") String agentKey,
            @Value("${lab.approval-delay-ms:2000}") long approvalDelayMs,
            @Value("${lab.reconciliation-interval-ms:30000}") long reconciliationIntervalMs,
            @Value("${lab.ledger-charge-amount:100}") int ledgerChargeAmount) {
        this.implementation = switch (implementation.toLowerCase()) {
            case "baseline" -> Implementation.BASELINE;
            case "protected" -> Implementation.PROTECTED;
            case "stronger" -> Implementation.STRONGER;
            default -> throw new IllegalArgumentException(
                    "lab.implementation must be baseline|protected|stronger, was: " + implementation);
        };
        this.topic = topic;
        this.consumerGroup = consumerGroup;
        this.auditDir = auditDir;
        this.agentKey = agentKey;
        this.approvalDelayMs = approvalDelayMs;
        this.reconciliationIntervalMs = reconciliationIntervalMs;
        this.ledgerChargeAmount = ledgerChargeAmount;
    }

    public boolean isBaseline() {
        return implementation == Implementation.BASELINE;
    }

    public boolean isProtected() {
        return implementation == Implementation.PROTECTED;
    }

    public boolean isStronger() {
        return implementation == Implementation.STRONGER;
    }

    /** Protected and stronger share the idempotency + state-validation behaviour. */
    public boolean hasIdempotency() {
        return implementation != Implementation.BASELINE;
    }

    public String implementationName() {
        return implementation.name().toLowerCase();
    }

    public String topic() {
        return topic;
    }

    public String consumerGroup() {
        return consumerGroup;
    }

    public String auditDir() {
        return auditDir;
    }

    /** Expected X-Agent-Key value; empty means any non-empty key is accepted (lab only). */
    public String agentKey() {
        return agentKey;
    }

    /** Delay after which the scripted stand-in approver approves a charge (stronger only). */
    public long approvalDelayMs() {
        return approvalDelayMs;
    }

    public long reconciliationIntervalMs() {
        return reconciliationIntervalMs;
    }

    /** Synthetic ledger charge amount, in synthetic units. No real money. */
    public int ledgerChargeAmount() {
        return ledgerChargeAmount;
    }
}
