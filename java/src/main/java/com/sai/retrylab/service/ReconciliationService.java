package com.sai.retrylab.service;

import com.sai.retrylab.config.LabConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Periodic reconciliation sweep (stronger implementation only).
 * Compares the durable workflow table against the ledger and the
 * side-effect ("stock") tables, and acts on mismatches. Every sweep —
 * including a clean one — writes one row to
 * {@code reconciliation_runs} with the mismatch count and the actions
 * taken, so the sweep itself is auditable.
 *
 * <p>Invariants checked (the "stock table" here is the reservation rows
 * in {@code side_effects}; there is no separate stock table):
 * <ol>
 *   <li>A workflow step marked complete must have a matching
 *       side-effect row. If it does not, the sweep cannot safely
 *       re-execute (it cannot know the step's intent) — it flags the
 *       mismatch for human review.</li>
 *   <li>A side-effect row must be reflected in the workflow table. If
 *       it is not (e.g. the completion update was lost), the sweep marks
 *       the step complete so the workflow table matches reality.</li>
 *   <li>A ledger charge on a CANCELLED order must have a compensating
 *       reversal. If none exists, the sweep inserts a reversal entry
 *       (kind {@code reversal}, negative amount, synthetic units).</li>
 * </ol>
 * Reconciliation is periodic, not continuous: inconsistencies existing
 * between sweeps are not caught until the next sweep.
 */
@Component
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    /** Workflow step -&gt; side-effect kind it produces (confirm is consumer-applied). */
    private static final Map<String, String> STEP_KIND = Map.of(
            "reserve", "reservation",
            "charge", "charge",
            "confirm", "confirmation");

    private final JdbcTemplate jdbc;
    private final LabConfig config;

    public ReconciliationService(JdbcTemplate jdbc, LabConfig config) {
        this.jdbc = jdbc;
        this.config = config;
    }

    @Scheduled(fixedDelayString = "${lab.reconciliation-interval-ms:30000}",
            initialDelayString = "10000")
    public void sweep() {
        if (!config.isStronger()) {
            return;
        }
        List<String> actions = new ArrayList<>();
        int mismatches = 0;

        mismatches += checkCompletedStepsHaveSideEffects(actions);
        mismatches += checkSideEffectsReflectedInWorkflow(actions);
        mismatches += checkCancelledOrdersHaveReversals(actions);

        jdbc.update("INSERT INTO reconciliation_runs(started_at, mismatches_found, actions_taken) "
                        + "VALUES (now(), ?, ?)",
                mismatches, actions.isEmpty() ? "none" : String.join("; ", actions));
        if (mismatches > 0) {
            log.warn("Reconciliation sweep: {} mismatch(es): {}", mismatches, actions);
        } else {
            log.debug("Reconciliation sweep: no mismatches");
        }
    }

    /** Invariant 1: completed step -&gt; side-effect row exists, else FLAG. */
    private int checkCompletedStepsHaveSideEffects(List<String> actions) {
        int mismatches = 0;
        var workflows = jdbc.queryForList(
                "SELECT order_id, completed_steps FROM workflow_state");
        for (Map<String, Object> w : workflows) {
            String orderId = (String) w.get("order_id");
            for (String step : splitSteps((String) w.get("completed_steps"))) {
                String kind = STEP_KIND.get(step);
                if (kind == null) {
                    continue; // 'create' is not a side effect
                }
                Long n = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM side_effects WHERE order_id = ? AND kind = ?",
                        Long.class, orderId, kind);
                if (n == null || n == 0) {
                    mismatches++;
                    actions.add("FLAGGED: order " + orderId + " step " + step
                            + " marked complete but no " + kind + " side effect found");
                }
            }
        }
        return mismatches;
    }

    /** Invariant 2: side-effect row -&gt; workflow step marked complete, else MARK. */
    private int checkSideEffectsReflectedInWorkflow(List<String> actions) {
        int mismatches = 0;
        var effects = jdbc.queryForList(
                "SELECT DISTINCT order_id, kind FROM side_effects");
        for (Map<String, Object> e : effects) {
            String orderId = (String) e.get("order_id");
            String kind = (String) e.get("kind");
            String step = STEP_KIND.entrySet().stream()
                    .filter(entry -> entry.getValue().equals(kind))
                    .map(Map.Entry::getKey)
                    .findFirst().orElse(null);
            if (step == null) {
                continue;
            }
            var rows = jdbc.queryForList(
                    "SELECT completed_steps FROM workflow_state WHERE order_id = ?", orderId);
            if (rows.isEmpty()) {
                mismatches++;
                actions.add("FLAGGED: order " + orderId + " has a " + kind
                        + " side effect but no workflow state row");
                continue;
            }
            Set<String> completed = new HashSet<>(splitSteps((String) rows.get(0).get("completed_steps")));
            if (!completed.contains(step)) {
                mismatches++;
                completed.add(step);
                jdbc.update("UPDATE workflow_state SET completed_steps = ?, updated_at = now() "
                                + "WHERE order_id = ?",
                        String.join(",", completed), orderId);
                actions.add("MARKED_COMPLETE: order " + orderId + " step " + step
                        + " had a " + kind + " side effect but was not marked complete");
            }
        }
        return mismatches;
    }

    /** Invariant 3: charge on a CANCELLED order -&gt; compensating reversal, else REVERSE. */
    private int checkCancelledOrdersHaveReversals(List<String> actions) {
        int mismatches = 0;
        var charges = jdbc.queryForList(
                "SELECT l.id, l.order_id, l.amount FROM ledger_entries l "
                        + "JOIN orders o ON o.order_id = l.order_id "
                        + "WHERE l.kind = 'charge' AND o.state = 'CANCELLED' "
                        + "AND NOT EXISTS (SELECT 1 FROM ledger_entries r "
                        + "WHERE r.order_id = l.order_id AND r.kind = 'reversal')");
        for (Map<String, Object> c : charges) {
            String orderId = (String) c.get("order_id");
            int amount = ((Number) c.get("amount")).intValue();
            // Synthetic units only — a compensating ledger entry, no real money.
            jdbc.update("INSERT INTO ledger_entries(order_id, kind, amount, created_at) "
                            + "VALUES (?, 'reversal', ?, now())",
                    orderId, -amount);
            mismatches++;
            actions.add("COMPENSATING_REVERSAL: order " + orderId
                    + " charged " + amount + " (synthetic units) but cancelled; "
                    + "inserted reversal of " + (-amount));
        }
        return mismatches;
    }

    private static List<String> splitSteps(String completedSteps) {
        if (completedSteps == null || completedSteps.isBlank()) {
            return List.of();
        }
        return Arrays.asList(completedSteps.split(","));
    }
}
