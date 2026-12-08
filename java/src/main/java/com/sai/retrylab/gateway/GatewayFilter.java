package com.sai.retrylab.gateway;

import com.sai.retrylab.audit.GatewayAuditLogger;
import com.sai.retrylab.config.LabConfig;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.ContentCachingResponseWrapper;

import java.io.IOException;
import java.util.UUID;

/**
 * The gateway: the agent's ONLY path to the transaction service.
 * Applies to {@code /api/orders/**}; admin endpoints are test-only and
 * are not gatewayed.
 *
 * <p>Per call, in order:
 * <ol>
 *   <li>Auth — {@code X-Agent-Key} must be present; when env
 *       {@code LAB_AGENT_KEY} is set it must match exactly. A missing or
 *       wrong key is rejected with 401 and audited as {@code rejected}.
 *       The key value is never written to the audit log.</li>
 *   <li>Dispatch — the controller executes the step. The response is
 *       buffered (never streamed to the client yet).</li>
 *   <li>Failure injection — if the step is armed with {@code drop} or
 *       {@code delay}, the buffered response is discarded AFTER the step
 *       has committed: {@code delay} first holds the response for
 *       {@code delay_ms} (so the agent's own timeout fires first — the
 *       scenario-2 canonical case), {@code drop} discards immediately.
 *       The client receives an empty response and no business result, so
 *       it treats the call as failed and retries — while the side effect
 *       has already committed. Injection applies only to 2xx responses:
 *       a call that already failed visibly (e.g. 409) needs no fault.</li>
 *   <li>Audit — one JSON receipt per call (see {@code GatewayAuditLogger}).
 *       Status: {@code ok} | {@code timeout} (injection fired) |
 *       {@code rejected} (auth failure or 409) | {@code duplicate_replay}
 *       (controller flagged a replayed idempotency key) | {@code error}
 *       (5xx / other failures). Run context comes from the
 *       {@code X-Run-Id}, {@code X-Scenario}, {@code X-Implementation}
 *       and {@code X-Arm} headers, with defaults when absent.</li>
 * </ol>
 */
@Component
@Order(1)
public class GatewayFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(GatewayFilter.class);

    private final LabConfig config;
    private final InjectionService injection;
    private final GatewayAuditLogger audit;

    public GatewayFilter(LabConfig config, InjectionService injection, GatewayAuditLogger audit) {
        this.config = config;
        this.injection = injection;
        this.audit = audit;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain chain) throws ServletException, IOException {
        String path = request.getRequestURI();
        if (!path.startsWith("/api/orders")) {
            chain.doFilter(request, response);
            return;
        }
        String rid = UUID.randomUUID().toString();
        String step = stepFromPath(path);
        String action = "order." + step;
        String runId = headerOr(request, "X-Run-Id", "default");
        String scenario = headerOr(request, "X-Scenario", "");
        String arm = headerOr(request, "X-Arm", "");
        String implementation = headerOr(request, "X-Implementation", config.implementationName());
        String idempotencyKey = headerOr(request, "Idempotency-Key", "");

        // 1. Auth.
        String agentKey = request.getHeader("X-Agent-Key");
        if (agentKey == null || agentKey.isBlank()
                || (!config.agentKey().isBlank() && !config.agentKey().equals(agentKey))) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType("application/json");
            response.getWriter().write("{\"error\":\"missing or invalid X-Agent-Key\"}");
            audit.log(runId, rid, action, "rejected", idempotencyKey,
                    businessKeyFrom(request), scenario, implementation, arm, step,
                    "auth rejected");
            return;
        }

        // 2. Dispatch with the response buffered.
        ContentCachingResponseWrapper wrapped = new ContentCachingResponseWrapper(response);
        chain.doFilter(request, wrapped);
        int status = wrapped.getStatus();

        // 3. Failure injection (2xx only — the step committed, the agent must not see it).
        String detail = (String) request.getAttribute("audit.detail");
        String auditStatus;
        InjectionService.InjectionConfig fault = injection.forStep(step);
        boolean faultArmed = ("drop".equals(fault.mode()) || "delay".equals(fault.mode()))
                && status >= 200 && status < 300;
        if (faultArmed) {
            if ("delay".equals(fault.mode()) && fault.delayMs() > 0) {
                try {
                    Thread.sleep(fault.delayMs());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Injection delay interrupted for rid {}", rid);
                }
            }
            // Discard the buffered response: do NOT copy it to the real
            // response, so the client receives an empty response and no
            // business result. The side effect has already committed.
            auditStatus = "timeout";
            detail = "injection=" + fault.mode() + " step=" + step
                    + " delay_ms=" + fault.delayMs() + " seed=" + fault.seed()
                    + (detail == null ? "" : " " + detail);
        } else {
            wrapped.copyBodyToResponse();
            auditStatus = resolveStatus(request, status);
        }

        // 4. Audit receipt.
        audit.log(runId, rid, action, auditStatus, idempotencyKey,
                businessKeyFrom(request), scenario, implementation, arm, step,
                detail == null ? "" : detail);
    }

    private String resolveStatus(HttpServletRequest request, int httpStatus) {
        if (Boolean.TRUE.equals(request.getAttribute("audit.duplicateReplay"))) {
            return "duplicate_replay";
        }
        if (httpStatus == HttpServletResponse.SC_UNAUTHORIZED || httpStatus == 409) {
            return "rejected";
        }
        if (httpStatus >= 500) {
            return "error";
        }
        if (httpStatus >= 400) {
            return "error";
        }
        return "ok";
    }

    /** Order id from the path (/api/orders/{id}/...), or from the controller for create. */
    private String businessKeyFrom(HttpServletRequest request) {
        Object attr = request.getAttribute("audit.businessKey");
        if (attr != null) {
            return attr.toString();
        }
        String[] parts = request.getRequestURI().split("/");
        // /api/orders/{id}[/{step}]
        return parts.length >= 4 ? parts[3] : "";
    }

    private String stepFromPath(String path) {
        String[] parts = path.split("/");
        if (parts.length == 3) {
            // POST /api/orders
            return "create";
        }
        if (parts.length >= 5) {
            return switch (parts[4]) {
                case "reserve", "charge", "confirm", "cancel" -> parts[4];
                default -> "unknown";
            };
        }
        if (parts.length == 4) {
            return "get";
        }
        return "unknown";
    }

    private String headerOr(HttpServletRequest request, String name, String fallback) {
        String value = request.getHeader(name);
        return value == null ? fallback : value;
    }
}
