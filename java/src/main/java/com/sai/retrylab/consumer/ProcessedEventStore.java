package com.sai.retrylab.consumer;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * Persistent processed-events dedup for the consumer.
 *
 * <p>Reuses the ingestion lab's {@code DedupStore.recordIfNew} contract
 * — {@code true} if this event id is new (record it), {@code false} if
 * it is a duplicate — but persisted in Postgres ({@code processed_events})
 * instead of in memory, so a redelivery after a restart is still
 * recognised. The insert is atomic (primary key on {@code event_id}),
 * so concurrent redeliveries cannot both be admitted.
 */
@Component
public class ProcessedEventStore {

    private final JdbcTemplate jdbc;

    public ProcessedEventStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * @return true if this eventId is new (recorded); false if already processed.
     */
    public boolean recordIfNew(String eventId, String orderId) {
        int inserted = jdbc.update(
                "INSERT INTO processed_events(event_id, order_id, processed_at) "
                        + "VALUES (?, ?, now()) ON CONFLICT (event_id) DO NOTHING",
                eventId, orderId);
        return inserted == 1;
    }
}
