package com.sai.retrylab.gateway;

import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Deterministic, seeded fault-injection state for the gateway.
 *
 * <p>Armed per step (reserve | charge | confirm) via the admin endpoint.
 * While a step is armed with mode {@code drop} or {@code delay}, every
 * call to that step executes (the side effect commits) and then has its
 * response discarded by the gateway — that is the timeout-after-commit
 * mechanism under test. The harness arms injection around the targeted
 * call and disarms it afterwards, so "every call while armed" is
 * deterministic for a run. The {@code seed} is recorded with the config
 * (and in the audit receipt detail) so each injected fault is
 * reproducible by its parameters; it does not randomise which calls are
 * faulted. Mode {@code none} disarms the step.
 */
@Component
public class InjectionService {

    public record InjectionConfig(String mode, long delayMs, long seed) {
    }

    public static final InjectionConfig NONE = new InjectionConfig("none", 0, 0);

    private final Map<String, InjectionConfig> configs = new ConcurrentHashMap<>();

    public InjectionConfig arm(String step, String mode, long delayMs, long seed) {
        InjectionConfig config = new InjectionConfig(mode, delayMs, seed);
        configs.put(step, config);
        return config;
    }

    public InjectionConfig forStep(String step) {
        return configs.getOrDefault(step, NONE);
    }

    /** Current config for all injectable steps, in workflow order. */
    public Map<String, InjectionConfig> all() {
        Map<String, InjectionConfig> out = new LinkedHashMap<>();
        out.put("reserve", forStep("reserve"));
        out.put("charge", forStep("charge"));
        out.put("confirm", forStep("confirm"));
        return out;
    }
}
