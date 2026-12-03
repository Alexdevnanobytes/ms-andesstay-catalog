// =====================================================================================================
// RecentEvents · ms-andesstay-catalog
// ROL KAFKA: OBSERVABILIDAD. Guarda en memoria los últimos 100 eventos publicados, consumidos o enviados
//            a la DLT, con tópico, partición, offset, clave y resultado.
// USO      : lo llenan KafkaCatalogPublisher, ReservationEventListener y el manejador de errores de
//            KafkaConfig; lo lee EventsController (GET /internal/events/recent) y el BFF lo muestra al
//            rol ADMIN en GET /api/kafka/events/catalog.
// =====================================================================================================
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
    // Tipo de registro y forma de cada fila del historial (se serializa tal cual a JSON).
    public enum Direction { PUBLICADO, CONSUMIDO, ERROR }
    public record Entry(Instant at, Direction direction, String topic, int partition, long offset,
                        String key, String eventId, String eventType, String outcome) { }

    private static final int MAX = 100;
    // Deque concurrente: los hilos consumidores y el callback del productor escriben al mismo tiempo.
    private final Deque<Entry> entries = new ConcurrentLinkedDeque<>();

    // -------------------------------------------------------------------------------------------------
    // [PUBLICADO] Lo llama el productor cuando el broker confirma el mensaje.
    // -------------------------------------------------------------------------------------------------
    public void published(String topic, int partition, long offset, String key, String eventId, String eventType) {
        add(new Entry(Instant.now(), Direction.PUBLICADO, topic, partition, offset, key, eventId, eventType, "OK"));
    }

    // -------------------------------------------------------------------------------------------------
    // [CONSUMIDO] Lo llama el listener después de procesar el mensaje (outcome = resultado del negocio).
    // -------------------------------------------------------------------------------------------------
    public void consumed(ConsumerRecord<?, ?> r, String eventId, String eventType, String outcome) {
        add(new Entry(Instant.now(), Direction.CONSUMIDO, r.topic(), r.partition(), r.offset(), String.valueOf(r.key()),
            eventId, eventType, outcome));
    }

    // -------------------------------------------------------------------------------------------------
    // [ERROR] Lo llama el recuperador de KafkaConfig cuando el mensaje se manda a la DLT.
    //   Se guarda la causa raíz para que el mensaje sea legible.
    // -------------------------------------------------------------------------------------------------
    public void failed(ConsumerRecord<?, ?> r, Throwable ex) {
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) root = root.getCause();
        add(new Entry(Instant.now(), Direction.ERROR, r.topic(), r.partition(), r.offset(), String.valueOf(r.key()),
            null, null, "Enviado a DLT: " + root.getMessage()));
    }

    // -------------------------------------------------------------------------------------------------
    // [LEER] Copia del historial, del más reciente al más antiguo.
    // -------------------------------------------------------------------------------------------------
    public List<Entry> latest() { return new ArrayList<>(entries); }

    // Agrega al inicio y descarta los más antiguos sobre el máximo.
    private void add(Entry e) {
        entries.addFirst(e);
        while (entries.size() > MAX) entries.pollLast();
    }
}
