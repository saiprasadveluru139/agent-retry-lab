package com.sai.retrylab;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Agent Retry Lab entry point — gateway + transaction service in one
 * deployable. Synthetic experiment only: a generic order workflow used
 * to measure agent-retry / duplicate-execution semantics. No real money
 * moves, no payment provider is involved.
 *
 * <p>The safeguard design is selected by env {@code LAB_IMPLEMENTATION}
 * (baseline | protected | stronger); see {@code LabConfig}. The gateway
 * is a servlet filter ({@code GatewayFilter}); the transaction service
 * is {@code OrderService}; the confirmation consumer is
 * {@code OrderEventConsumer}. This file is only written here — it is
 * NOT built or run by this task.
 */
@SpringBootApplication
@EnableScheduling
public class AgentRetryLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(AgentRetryLabApplication.class, args);
    }
}
