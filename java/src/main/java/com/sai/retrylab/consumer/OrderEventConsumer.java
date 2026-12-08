package com.sai.retrylab.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sai.retrylab.config.LabConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer: applies the downstream effects of order events.
 * The transaction service emits events via the outbox; this consumer is
 * the confirmation emitter — when it processes an
 * {@code order.confirmed} event it records the confirmation side effect
 * in {@code side_effects} (kind {@code confirmation}).
 *
 * <p>Dedup behaviour by implementation (scenario 3):
 * <ul>
 *   <li><b>baseline</b> — no dedup: a redelivered event is applied a
 *       second time, producing a second confirmation row. That is the
 *       duplicate the scenario measures.</li>
 *   <li><b>protected / stronger</b> — the event id is recorded in
 *       {@code processed_events} first (see {@code ProcessedEventStore},
 *       reusing the ingestion lab's dedup logic); a redelivery is
 *       dropped without re-applying the effect.</li>
 * </ul>
 * Other event types carry no downstream effect in this lab; they are
 * still dedup-recorded in protected/stronger so a redelivery of any
 * event is recognised. A record that fails to process is logged and
 * acknowledged anyway, to avoid a poison pill stalling the consumer.
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final JdbcTemplate jdbc;
    private final LabConfig config;
    private final ProcessedEventStore processed;
    private final ObjectMapper mapper = new ObjectMapper();

    public OrderEventConsumer(JdbcTemplate jdbc, LabConfig config, ProcessedEventStore processed) {
        this.jdbc = jdbc;
        this.config = config;
        this.processed = processed;
    }

    /** Event payload as written to the outbox by {@code OrderService}. */
    public record OrderEventMessage(String event_id, String order_id, String event_type,
                                    String state, long ts) {
    }

    @KafkaListener(topics = "${lab.topic}", groupId = "${lab.consumer-group:retry-lab-consumer}")
    public void consume(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            OrderEventMessage event = mapper.readValue(record.value(), OrderEventMessage.class);
            if (config.hasIdempotency()) {
                if (!processed.recordIfNew(event.event_id(), event.order_id())) {
                    log.info("Duplicate delivery dropped: event {} for order {}",
                            event.event_id(), event.order_id());
                    ack.acknowledge();
                    return;
                }
            }
            apply(event);
        } catch (Exception e) {
            log.error("Failed to process record (acknowledging to avoid a poison pill): {}",
                    record.value(), e);
        }
        ack.acknowledge();
    }

    private void apply(OrderEventMessage event) {
        if ("order.confirmed".equals(event.event_type())) {
            jdbc.update("INSERT INTO side_effects(order_id, kind, created_at) "
                            + "VALUES (?, 'confirmation', now())",
                    event.order_id());
            log.info("Confirmation applied for order {}", event.order_id());
        }
        // order.created / order.reserved / order.charged carry no
        // downstream effect in this lab.
    }
}
