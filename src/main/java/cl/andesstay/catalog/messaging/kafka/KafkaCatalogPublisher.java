package cl.andesstay.catalog.messaging.kafka;

import cl.andesstay.catalog.UnitChanged;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Productor Kafka del tópico catalog-events. Escucha el evento de dominio después del commit y lo
 * envía con clave = unitId: los eventos de una misma unidad quedan ordenados en una partición.
 * El envío es asíncrono; el resultado (partición y offset) se registra.
 */
@Component
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaCatalogPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaCatalogPublisher.class);
    private final KafkaTemplate<String, Object> template;
    private final KafkaTopicsProperties topics;
    private final RecentEvents recent;

    public KafkaCatalogPublisher(KafkaTemplate<String, Object> template, KafkaTopicsProperties topics, RecentEvents recent) {
        this.template = template; this.topics = topics; this.recent = recent;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void on(UnitChanged change) {
        CatalogEvent event = CatalogEvent.from(change);
        String topic = topics.catalogTopic();
        try {
            template.send(topic, event.unitId(), event).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Kafka: no se pudo publicar {} ({}) de la unidad {}", event.eventId(), event.eventType(),
                        event.unitId(), ex);
                    return;
                }
                var meta = result.getRecordMetadata();
                log.info("Kafka publicado topic={} partition={} offset={} key={} eventId={} type={}",
                    topic, meta.partition(), meta.offset(), event.unitId(), event.eventId(), event.eventType());
                recent.published(topic, meta.partition(), meta.offset(), event.unitId(), event.eventId(), event.eventType());
            });
        } catch (RuntimeException ex) {
            // Sin metadatos del cluster en max.block.ms (broker caído): el cambio ya está guardado.
            // Mejora posterior: patrón outbox para reintentar la publicación desde la base de datos.
            log.error("Kafka no disponible: evento {} ({}) de la unidad {} no publicado",
                event.eventId(), event.eventType(), event.unitId(), ex);
        }
    }
}
