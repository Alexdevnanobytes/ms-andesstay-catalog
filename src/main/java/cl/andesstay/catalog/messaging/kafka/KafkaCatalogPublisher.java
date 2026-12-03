// =====================================================================================================
// KafkaCatalogPublisher · ms-andesstay-catalog
// ROL KAFKA: PRODUCTOR del tópico "catalog-events" (lo consume ms-andesstay-reservations).
// QUÉ HACE : toma el evento de dominio UnitChanged (alta, edición, desactivación, asignación o
//            liberación de una unidad), lo convierte al DTO CatalogEvent y lo envía con KafkaTemplate.
// FLUJO    : CatalogService -> UnitChanged -> [commit en BD] -> on() -> KafkaTemplate.send()
//            -> broker (acks=all) -> callback con partición/offset -> log + RecentEvents.
// =====================================================================================================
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
// Solo existe si Kafka está habilitado (KAFKA_ENABLED=true, valor por defecto). En pruebas sin broker se apaga.
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaCatalogPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaCatalogPublisher.class);
    // KafkaTemplate lo crea Spring Boot con la configuración spring.kafka.producer.* de application.yml
    // (acks=all, idempotencia, JsonSerializer sin headers de tipo Java).
    private final KafkaTemplate<String, Object> template;
    private final KafkaTopicsProperties topics;   // nombres de tópicos desde variables de entorno
    private final RecentEvents recent;            // historial en memoria para /internal/events/recent

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public KafkaCatalogPublisher(KafkaTemplate<String, Object> template, KafkaTopicsProperties topics, RecentEvents recent) {
        this.template = template; this.topics = topics; this.recent = recent;
    }

    // -------------------------------------------------------------------------------------------------
    // [PUBLICAR] Evento de dominio -> mensaje Kafka.
    // AFTER_COMMIT: solo se ejecuta si el cambio de la unidad se confirmó en la base de datos.
    //   Si hubo rollback, no se publica nada (Kafka nunca anuncia algo que no quedó guardado).
    // fallbackExecution = true: también se ejecuta si el evento se publica fuera de una transacción.
    // -------------------------------------------------------------------------------------------------
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void on(UnitChanged change) {
        // 1) Traducir el evento interno al contrato público (DTO versionado con schemaVersion).
        CatalogEvent event = CatalogEvent.from(change);
        String topic = topics.catalogTopic();
        try {
            // 2) Enviar: tópico, CLAVE = unitId (define la partición y garantiza el orden por unidad) y valor = DTO.
            //    send() es asíncrono: devuelve un CompletableFuture y no bloquea la petición HTTP.
            template.send(topic, event.unitId(), event).whenComplete((result, ex) -> {
                // 3a) El broker rechazó o no confirmó el mensaje tras los reintentos del productor.
                if (ex != null) {
                    log.error("Kafka: no se pudo publicar {} ({}) de la unidad {}", event.eventId(), event.eventType(),
                        event.unitId(), ex);
                    return;
                }
                // 3b) Confirmado por el broker: registrar partición y offset asignados.
                var meta = result.getRecordMetadata();
                log.info("Kafka publicado topic={} partition={} offset={} key={} eventId={} type={}",
                    topic, meta.partition(), meta.offset(), event.unitId(), event.eventId(), event.eventType());
                recent.published(topic, meta.partition(), meta.offset(), event.unitId(), event.eventId(), event.eventType());
            });
        } catch (RuntimeException ex) {
            // 4) Sin metadatos del cluster en max.block.ms (broker caído): el cambio ya está guardado.
            // Mejora posterior: patrón outbox para reintentar la publicación desde la base de datos.
            log.error("Kafka no disponible: evento {} ({}) de la unidad {} no publicado",
                event.eventId(), event.eventType(), event.unitId(), ex);
        }
    }
}
