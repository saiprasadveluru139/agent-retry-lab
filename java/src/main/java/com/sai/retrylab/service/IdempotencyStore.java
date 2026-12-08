package com.sai.retrylab.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Idempotency-key store (protected / stronger only): one key per
 * (order_id, step) maps to the stored response. A request arriving with
 * an already-seen key returns the stored response without re-executing
 * the side effect.
 */
@Component
public class IdempotencyStore {

    private final JdbcTemplate jdbc;

    public IdempotencyStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Stored response JSON for this key, if the key has been seen before. */
    public Optional<String> find(String key) {
        var rows = jdbc.queryForList(
                "SELECT response_json FROM idempotency_keys WHERE \"key\" = ?", key);
        return rows.stream().findFirst().map(r -> (String) r.get("response_json"));
    }

    /** Store key -&gt; response. First writer wins; a concurrent duplicate insert is ignored. */
    public void store(String key, String orderId, String step, String responseJson) {
        jdbc.update("INSERT INTO idempotency_keys(\"key\", order_id, step, response_json, created_at) "
                        + "VALUES (?, ?, ?, ?, now()) ON CONFLICT (\"key\") DO NOTHING",
                key, orderId, step, responseJson);
    }
}
