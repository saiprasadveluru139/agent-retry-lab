package com.sai.retrylab.web;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.sai.retrylab.gateway.InjectionService;
import com.sai.retrylab.service.OrderService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Admin / test-only endpoints. These are NOT gatewayed (no agent key,
 * no audit receipt) and are for the experiment harness only.
 *
 * <ul>
 *   <li>{@code POST /api/admin/reset} — wipe all experiment state
 *       (orders, side effects, idempotency keys, outbox, workflow state,
 *       processed events, approvals, reconciliation runs, ledger) for a
 *       fresh run. Injection arming is NOT cleared by reset: arm
 *       injection after resetting.</li>
 *   <li>{@code POST /api/admin/injection
 *       {"step":"reserve|charge|confirm","mode":"drop|delay|none",
 *       "delay_ms":N,"seed":N}} — arm fault injection for the next calls
 *       to that step. While armed, the gateway executes the step and
 *       then discards the response (delay holds it for delay_ms first).</li>
 *   <li>{@code GET /api/admin/injection} — current injection config for
 *       all steps.</li>
 * </ul>
 */
@RestController
@RequestMapping("/api/admin")
public class AdminController {

    private static final java.util.Set<String> STEPS = java.util.Set.of("reserve", "charge", "confirm");
    private static final java.util.Set<String> MODES = java.util.Set.of("drop", "delay", "none");

    private final OrderService orders;
    private final InjectionService injection;

    public AdminController(OrderService orders, InjectionService injection) {
        this.orders = orders;
        this.injection = injection;
    }

    @PostMapping("/reset")
    public Map<String, Object> reset() {
        orders.resetAll();
        return Map.of("status", "reset");
    }

    public record InjectionRequest(
            String step,
            String mode,
            @JsonProperty("delay_ms") Long delayMs,
            @JsonProperty("seed") Long seed) {
    }

    @PostMapping("/injection")
    public Map<String, Object> arm(@RequestBody InjectionRequest body) {
        if (body.step() == null || !STEPS.contains(body.step())) {
            throw new IllegalArgumentException("step must be one of reserve|charge|confirm");
        }
        if (body.mode() == null || !MODES.contains(body.mode())) {
            throw new IllegalArgumentException("mode must be one of drop|delay|none");
        }
        long delayMs = body.delayMs() == null ? 0 : body.delayMs();
        long seed = body.seed() == null ? 0 : body.seed();
        if (delayMs < 0) {
            throw new IllegalArgumentException("delay_ms must be >= 0");
        }
        InjectionService.InjectionConfig config = injection.arm(body.step(), body.mode(), delayMs, seed);
        return toMap(body.step(), config);
    }

    @GetMapping("/injection")
    public Map<String, Object> current() {
        Map<String, Object> out = new LinkedHashMap<>();
        injection.all().forEach((step, config) -> out.put(step, toMap(step, config)));
        return out;
    }

    private Map<String, Object> toMap(String step, InjectionService.InjectionConfig config) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("step", step);
        out.put("mode", config.mode());
        out.put("delay_ms", config.delayMs());
        out.put("seed", config.seed());
        return out;
    }
}
