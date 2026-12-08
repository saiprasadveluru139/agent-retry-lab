package com.sai.retrylab.outbox;

import com.sai.retrylab.config.LabConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Outbox relay: polls the {@code outbox} table for unpublished rows and
 * publishes them to Kafka. The transaction service writes the outbox row
 * in the same transaction as the step, so an event is never lost if the
 * service crashes after the step commits; the relay retries unpublished
 * rows on the next tick.
 *
 * <p>If a publish succeeds but marking the row published fails (or the
 * process dies between the two), the row is published again on the next
 * tick — the event id is deterministic per (order, event type), so the
 * consumer's processed-events dedup recognises the redelivery.
 * If Kafka is unreachable the relay logs a warning and leaves rows
 * unpublished; the service stays up.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final JdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final LabConfig config;

    public OutboxRelay(JdbcTemplate jdbc, KafkaTemplate<String, String> kafka, LabConfig config) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.config = config;
    }

    @Scheduled(fixedDelay = 1000)
    public void publishPending() {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT id, order_id, event_type, payload FROM outbox "
                        + "WHERE published_at IS NULL ORDER BY id LIMIT 100");
        for (Map<String, Object> row : rows) {
            try {
                kafka.send(config.topic(), (String) row.get("order_id"), (String) row.get("payload"))
                        .get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Outbox publish failed for outbox id {} (will retry next tick): {}",
                        row.get("id"), e.toString());
                break;
            }
            jdbc.update("UPDATE outbox SET published_at = now() WHERE id = ?", row.get("id"));
        }
    }
}
