package cl.andesstay.catalog;

import jakarta.persistence.*;
import java.time.Instant;

/**
 * Registro de eventos externos ya procesados (tabla as_catalog_processed_events).
 * Kafka entrega "al menos una vez": si un evento llega repetido (reintento del productor, rebalanceo
 * del consumer group), su eventId ya está aquí y el consumidor lo descarta sin repetir efectos.
 */
@Entity
@Table(name = "as_catalog_processed_events")
public class ProcessedEvent {
    @Id @Column(length = 36) private String eventId;
    @Column(nullable = false, length = 40) private String eventType;
    @Column(nullable = false, length = 36) private String aggregateId;
    @Column(nullable = false, length = 200) private String outcome;
    @Column(nullable = false) private Instant processedAt;

    protected ProcessedEvent() { }
    public ProcessedEvent(String eventId, String eventType, String aggregateId, String outcome) {
        this.eventId = eventId; this.eventType = eventType; this.aggregateId = aggregateId;
        this.outcome = outcome; this.processedAt = Instant.now();
    }
    public String getEventId() { return eventId; }
    public String getOutcome() { return outcome; }
}
