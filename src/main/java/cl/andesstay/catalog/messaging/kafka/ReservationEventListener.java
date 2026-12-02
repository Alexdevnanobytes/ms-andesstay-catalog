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
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class ReservationEventListener {
    private static final Logger log = LoggerFactory.getLogger(ReservationEventListener.class);
    private final EventValidator validator;
    private final ReservationEventHandler handler;
    private final RecentEvents recent;

    public ReservationEventListener(EventValidator validator, ReservationEventHandler handler, RecentEvents recent) {
        this.validator = validator; this.handler = handler; this.recent = recent;
    }

    @KafkaListener(id = "catalog-reservation-events", topics = "${andesstay.kafka.reservation-topic}",
        groupId = "${andesstay.kafka.consumer-group}")
    public void onReservationEvent(ConsumerRecord<String, ReservationEvent> record) {
        ReservationEvent event = record.value();
        if (event == null) throw new InvalidEventException("Mensaje sin contenido (null)");
        validator.validate(event, event.schemaVersion(), ReservationEvent.SCHEMA_VERSION);
        if (!Objects.equals(record.key(), event.reservationId()))
            throw new InvalidEventException("La clave del mensaje (" + record.key() + ") no coincide con reservationId");
        String outcome = handler.onReservationChanged(event.eventId(), event.eventType(), event.reservationId());
        log.info("Kafka consumido topic={} partition={} offset={} key={} eventId={} type={} -> {}",
            record.topic(), record.partition(), record.offset(), record.key(), event.eventId(), event.eventType(), outcome);
        recent.consumed(record, event.eventId(), event.eventType(), outcome);
    }
}
