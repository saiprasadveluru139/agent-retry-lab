package com.sai.retrylab.service;

import java.util.Map;

/**
 * Workflow step definitions shared by the service, the step executor
 * and the recovery worker. One place, so the state machine cannot drift
 * between components.
 */
public final class WorkflowSteps {

    private WorkflowSteps() {
    }

    /** Step -&gt; state the order must be in before the step may run (protected/stronger). */
    public static final Map<String, String> REQUIRED_STATE = Map.of(
            "reserve", "DRAFT",
            "charge", "RESERVED",
            "confirm", "CHARGED");

    /** Step -&gt; state the order moves to when the step succeeds. */
    public static final Map<String, String> TARGET_STATE = Map.of(
            "reserve", "RESERVED",
            "charge", "CHARGED",
            "confirm", "CONFIRMED");

    /** Step -&gt; side-effect kind recorded synchronously by the service.
     * Confirm has no entry: the confirmation row is written by the consumer. */
    public static final Map<String, String> SIDE_EFFECT_KIND = Map.of(
            "reserve", "reservation",
            "charge", "charge");

    /** Step -&gt; next step in the workflow (null when the workflow is complete). */
    public static final Map<String, String> NEXT_STEP = Map.of(
            "reserve", "charge",
            "charge", "confirm");

    /** Step -&gt; outbox event type. */
    public static final Map<String, String> EVENT_TYPE = Map.of(
            "reserve", "order.reserved",
            "charge", "order.charged",
            "confirm", "order.confirmed");
}
