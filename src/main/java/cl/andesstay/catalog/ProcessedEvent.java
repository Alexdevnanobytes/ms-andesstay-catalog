// =====================================================================================================
// ProcessedEvent · ms-andesstay-catalog
// ROL KAFKA: IDEMPOTENCIA DEL CONSUMIDOR. Entidad JPA de la tabla as_catalog_processed_events
//            (migración Flyway V3). Cada fila es un evento de reservation-events ya procesado.
// POR QUÉ  : Kafka garantiza entrega "al menos una vez"; un reintento o un rebalanceo puede entregar el
//            mismo mensaje dos veces. La clave primaria eventId impide procesarlo de nuevo.
// =====================================================================================================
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
    @Id @Column(length = 36) private String eventId;                  // id único del evento (PK)
    @Column(nullable = false, length = 40) private String eventType;   // ej. reservation.status.cancelada
    @Column(nullable = false, length = 36) private String aggregateId; // reservationId al que se refiere
    @Column(nullable = false, length = 200) private String outcome;    // resultado del procesamiento
    @Column(nullable = false) private Instant processedAt;

    // -------------------------------------------------------------------------------------------------
    // Constructores (el vacío lo exige JPA).
    // -------------------------------------------------------------------------------------------------
    protected ProcessedEvent() { }
    public ProcessedEvent(String eventId, String eventType, String aggregateId, String outcome) {
        this.eventId = eventId; this.eventType = eventType; this.aggregateId = aggregateId;
        this.outcome = outcome; this.processedAt = Instant.now();
    }
    // -------------------------------------------------------------------------------------------------
    // Getters.
    // -------------------------------------------------------------------------------------------------
    public String getEventId() { return eventId; }
    public String getOutcome() { return outcome; }
}
