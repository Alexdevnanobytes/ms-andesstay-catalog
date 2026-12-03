// =====================================================================================================
// ReservationEventListener · ms-andesstay-catalog
// ROL KAFKA: CONSUMIDOR del tópico "reservation-events" (lo publica ms-andesstay-reservations).
//            Consumer group: andesstay-catalog-group · 3 hilos (uno por partición).
// QUÉ HACE : recibe cada mensaje ya deserializado como ReservationEvent, lo valida (contrato + clave) y
//            delega la reacción de negocio en ReservationEventHandler. No contiene lógica de negocio.
// FLUJO    : broker -> ErrorHandlingDeserializer(JsonDeserializer) -> onReservationEvent() -> EventValidator
//            -> ReservationEventHandler -> commit del offset. Si lanza excepción -> DefaultErrorHandler
//            (reintentos) -> reservation-events.DLT.
// =====================================================================================================
package cl.andesstay.catalog.messaging.kafka;

import cl.andesstay.catalog.ReservationEventHandler;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumidor del tópico reservation-events (grupo andesstay-catalog-group).
 *
 * Solo hace mensajería: valida el contrato y la clave, delega en ReservationEventHandler (negocio) y
 * registra el resultado. El offset se confirma después de procesar cada registro (ack-mode record).
 * Si algo falla, el DefaultErrorHandler de KafkaConfig reintenta y, al agotar, envía a reservation-events.DLT.
 */
@Component
// Solo existe si Kafka está habilitado (KAFKA_ENABLED=true, valor por defecto).
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class ReservationEventListener {
    private static final Logger log = LoggerFactory.getLogger(ReservationEventListener.class);
    private final EventValidator validator;          // Bean Validation del DTO + versión de contrato
    private final ReservationEventHandler handler;   // lógica de negocio (idempotente)
    private final RecentEvents recent;               // historial para /internal/events/recent

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public ReservationEventListener(EventValidator validator, ReservationEventHandler handler, RecentEvents recent) {
        this.validator = validator; this.handler = handler; this.recent = recent;
    }

    // -------------------------------------------------------------------------------------------------
    // [CONSUMIR] Un mensaje de reservation-events.
    // @KafkaListener: Spring crea el consumidor con spring.kafka.consumer.* (sin auto-commit,
    //   earliest, read_committed) y lo une al grupo. Tópico y grupo vienen de variables de entorno.
    // Si el método termina sin excepción, el offset se confirma (ack-mode: record).
    // -------------------------------------------------------------------------------------------------
    @KafkaListener(id = "catalog-reservation-events", topics = "${andesstay.kafka.reservation-topic}",
        groupId = "${andesstay.kafka.consumer-group}")
    public void onReservationEvent(ConsumerRecord<String, ReservationEvent> record) {
        // 1) Valor ya convertido de JSON a ReservationEvent por el JsonDeserializer.
        ReservationEvent event = record.value();
        if (event == null) throw new InvalidEventException("Mensaje sin contenido (null)");
        // 2) Validar el contrato: campos obligatorios, eventType permitido y schemaVersion soportada.
        //    Si falla -> InvalidEventException -> va directo a la DLT (no se reintenta).
        validator.validate(event, event.schemaVersion(), ReservationEvent.SCHEMA_VERSION);
        // 3) La clave del mensaje debe ser el reservationId del cuerpo (el productor particiona por reserva).
        if (!Objects.equals(record.key(), event.reservationId()))
            throw new InvalidEventException("La clave del mensaje (" + record.key() + ") no coincide con reservationId");
        // 4) Negocio: reaccionar al cambio de la reserva (idempotente por eventId).
        String outcome = handler.onReservationChanged(event.eventId(), event.eventType(), event.reservationId());
        // 5) Trazabilidad: tópico, partición, offset y resultado en el log y en /internal/events/recent.
        log.info("Kafka consumido topic={} partition={} offset={} key={} eventId={} type={} -> {}",
            record.topic(), record.partition(), record.offset(), record.key(), event.eventId(), event.eventType(), outcome);
        recent.consumed(record, event.eventId(), event.eventType(), outcome);
    }
}
