package com.sai.retrylab.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One JSON line per gateway call — the audit receipt that lets the
 * evaluator replay what the agent observed, decided, and retried.
 * Reuses the ingestion lab's {@code AuditLogger} pattern (synchronized
 * append, one line per decision) and the agent-sandbox broker's
 * five-field receipt schema ({@code ts}, {@code rid}, {@code username},
 * {@code action}, {@code status}), extended with the fields this
 * experiment needs.
 *
 * <p>Receipt fields: {@code ts, rid, username, action, status,
 * idempotency_key, business_key, run_id, scenario, implementation, arm,
 * step, detail}. Status values: ok | timeout | rejected |
 * duplicate_replay | error. One file per run:
 * {@code <AUDIT_DIR>/gateway-<run_id>.jsonl} (AUDIT_DIR defaults to
 * {@code ./audit}). The audit line never contains anything sensitive —
 * the agent key value is never written; {@code username} is the fixed
 * label {@code "agent"}.
 */
@Component
public class GatewayAuditLogger {

    private static final Logger log = LoggerFactory.getLogger(GatewayAuditLogger.class);

    private final ObjectMapper mapper = new ObjectMapper();
    private final String auditDir;

    public GatewayAuditLogger(@Value("${lab.audit-dir:./audit}") String auditDir) {
        this.auditDir = auditDir;
    }

    public synchronized void log(String runId, String rid, String action, String status,
                                 String idempotencyKey, String businessKey,
                                 String scenario, String implementation, String arm,
                                 String step, String detail) {
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("ts", Instant.now().toString());
        line.put("rid", rid);
        line.put("username", "agent");
        line.put("action", action);
        line.put("status", status);
        line.put("idempotency_key", idempotencyKey == null ? "" : idempotencyKey);
        line.put("business_key", businessKey == null ? "" : businessKey);
        line.put("run_id", runId == null || runId.isBlank() ? "default" : runId);
        line.put("scenario", scenario == null ? "" : scenario);
        line.put("implementation", implementation == null ? "" : implementation);
        line.put("arm", arm == null ? "" : arm);
        line.put("step", step == null ? "" : step);
        line.put("detail", detail == null ? "" : detail);
        Path file = Path.of(auditDir, "gateway-" + sanitize(runId) + ".jsonl");
        try {
            Files.createDirectories(file.getParent());
            try (BufferedWriter w = new BufferedWriter(new FileWriter(file.toFile(), true))) {
                w.write(mapper.writeValueAsString(line));
                w.newLine();
            }
        } catch (IOException e) {
            log.error("Failed to write audit line for rid {}", rid, e);
            throw new UncheckedIOException(e);
        }
    }

    private static String sanitize(String runId) {
        String safe = (runId == null || runId.isBlank()) ? "default" : runId;
        return safe.replaceAll("[^A-Za-z0-9._-]", "_");
    }
}
