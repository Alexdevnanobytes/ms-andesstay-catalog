package cl.andesstay.catalog.messaging.kafka;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

/**
 * Últimos eventos publicados y consumidos por este servicio, en memoria (máximo 100).
 * Se exponen en GET /internal/events/recent para demostrar la reacción a eventos casi en tiempo real.
 */
@Component
public class RecentEvents {
    public enum Direction { PUBLICADO, CONSUMIDO, ERROR }
    public record Entry(Instant at, Direction direction, String topic, int partition, long offset,
                        String key, String eventId, String eventType, String outcome) { }

    private static final int MAX = 100;
    private final Deque<Entry> entries = new ConcurrentLinkedDeque<>();

    public void published(String topic, int partition, long offset, String key, String eventId, String eventType) {
        add(new Entry(Instant.now(), Direction.PUBLICADO, topic, partition, offset, key, eventId, eventType, "OK"));
    }

    public void consumed(ConsumerRecord<?, ?> r, String eventId, String eventType, String outcome) {
        add(new Entry(Instant.now(), Direction.CONSUMIDO, r.topic(), r.partition(), r.offset(), String.valueOf(r.key()),
            eventId, eventType, outcome));
    }

    public void failed(ConsumerRecord<?, ?> r, Throwable ex) {
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) root = root.getCause();
        add(new Entry(Instant.now(), Direction.ERROR, r.topic(), r.partition(), r.offset(), String.valueOf(r.key()),
            null, null, "Enviado a DLT: " + root.getMessage()));
    }

    public List<Entry> latest() { return new ArrayList<>(entries); }

    private void add(Entry e) {
        entries.addFirst(e);
        while (entries.size() > MAX) entries.pollLast();
    }
}
