package dev.ledger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * At-least-once delivery: rows are marked published only after Kafka acknowledges them.
 * A crash in between resends the event, so consumers must de-duplicate on transferId.
 */
@Component
public class OutboxPublisher {
    private record Event(long id, String transferId, String payload) {}

    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;

    public OutboxPublisher(JdbcTemplate db, KafkaTemplate<String, String> kafka) {
        this.db = db;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelay = 200)
    @Transactional
    public void publish() throws Exception {
        // SKIP LOCKED lets several instances drain the table without taking the same rows.
        List<Event> events = db.query("SELECT id, transfer_id, payload FROM outbox WHERE published_at IS NULL "
                        + "ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED",
                (rs, n) -> new Event(rs.getLong("id"), rs.getString("transfer_id"), rs.getString("payload")));
        List<CompletableFuture<?>> sent = new ArrayList<>();
        for (Event e : events) {
            sent.add(kafka.send("transfers", e.transferId(), e.payload()));
        }
        for (CompletableFuture<?> f : sent) {
            f.get(10, TimeUnit.SECONDS);
        }
        db.batchUpdate("UPDATE outbox SET published_at = now() WHERE id = ?",
                events.stream().map(e -> new Object[] {e.id()}).toList());
    }
}
