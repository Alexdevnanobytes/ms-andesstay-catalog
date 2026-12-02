package cl.andesstay.catalog.messaging.kafka;

import static org.junit.jupiter.api.Assertions.*;

import cl.andesstay.catalog.AllocationRepository;
import cl.andesstay.catalog.CatalogController;
import cl.andesstay.catalog.CatalogService;
import cl.andesstay.catalog.ProcessedEventRepository;
import cl.andesstay.catalog.Unit;
import cl.andesstay.catalog.UnitType;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

/**
 * Flujo completo de Catalog con un broker Kafka embebido y H2:
 * - los cambios de unidades se publican en catalog-events;
 * - una reserva cancelada cuya asignación seguía activa se libera por reconciliación (y se publica unit.released);
 * - idempotencia por eventId y envío a reservation-events.DLT de mensajes inválidos o corruptos.
 */
@SpringBootTest(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "andesstay.kafka.dlt-replication-factor=1",
    "spring.datasource.url=jdbc:h2:mem:catalog-kafka;DB_CLOSE_DELAY=-1", "spring.datasource.driver-class-name=org.h2.Driver",
    "spring.datasource.username=sa", "spring.datasource.password=",
    "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.H2Dialect", "spring.jpa.hibernate.ddl-auto=create-drop",
    "spring.flyway.enabled=false", "internal.token=test-secret"
})
@EmbeddedKafka(partitions = 3, topics = {"reservation-events", "catalog-events", "reservation-events.DLT"})
@DirtiesContext
class KafkaEventFlowTest {
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaTemplate<String, Object> template;
    @Autowired CatalogService service;
    @Autowired AllocationRepository allocations;
    @Autowired ProcessedEventRepository processed;
    @Autowired RecentEvents recent;

    @Test void unitChangesArePublishedToCatalogEvents() {
        Unit unit = newUnit("H-" + shortId());
        List<String> found = readAll("catalog-events", Duration.ofSeconds(10),
            json -> json.contains(unit.getId()) && json.contains("unit.created"));
        assertFalse(found.isEmpty(), "unit.created publicado con la unidad nueva");
    }

    @Test void cancelledReservationReleasesStaleAllocationByReconciliation() {
        Unit unit = newUnit("C-" + shortId());
        String reservationId = UUID.randomUUID().toString();
        LocalDate start = LocalDate.now().plusDays(5);
        service.allocate(new CatalogController.AllocationRequest(reservationId, unit.getId(), start, start.plusDays(2)));

        ReservationEvent cancelled = reservationEvent(reservationId, unit.getId(), "reservation.status.cancelada", "CANCELADA");
        template.send("reservation-events", reservationId, cancelled);

        await(() -> !allocations.findById(reservationId).orElseThrow().isActive());
        assertTrue(processed.existsById(cancelled.eventId()));
        assertFalse(readAll("catalog-events", Duration.ofSeconds(10),
            json -> json.contains(reservationId) && json.contains("unit.released")).isEmpty(), "unit.released publicado");
    }

    @Test void repeatedEventIsProcessedOnlyOnce() {
        String reservationId = UUID.randomUUID().toString();
        ReservationEvent created = reservationEvent(reservationId, "unit-x", "reservation.created", "CREADA");

        template.send("reservation-events", reservationId, created);
        template.send("reservation-events", reservationId, created);

        await(() -> recent.latest().stream().filter(e -> created.eventId().equals(e.eventId())).count() == 2);
        assertEquals(1, recent.latest().stream()
            .filter(e -> created.eventId().equals(e.eventId()) && "DUPLICADO".equals(e.outcome())).count());
    }

    @Test void invalidAndCorruptMessagesGoToDeadLetterTopic() throws Exception {
        String reservationId = UUID.randomUUID().toString();
        ReservationEvent wrongKey = reservationEvent(reservationId, "unit-x", "reservation.created", "CREADA");
        template.send("reservation-events", "otra-clave", wrongKey).get();
        var rawFactory = new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
            new StringSerializer(), new StringSerializer());
        new KafkaTemplate<>(rawFactory).send("reservation-events", reservationId, "{esto no es json").get();
        rawFactory.destroy();

        List<String> dlt = readAll("reservation-events.DLT", Duration.ofSeconds(15), json -> true);
        assertTrue(dlt.stream().anyMatch(v -> v.contains(wrongKey.eventId())), dlt.toString());
        assertTrue(dlt.stream().anyMatch(v -> v.contains("{esto no es json")), dlt.toString());
    }

    private Unit newUnit(String code) {
        return service.create(new CatalogController.UnitRequest(code, UnitType.CABANA, "Unidad de prueba Kafka", new BigDecimal("45000")));
    }

    private static String shortId() { return UUID.randomUUID().toString().substring(0, 6); }

    private ReservationEvent reservationEvent(String reservationId, String unitId, String type, String status) {
        return new ReservationEvent(UUID.randomUUID().toString(), 1, type, Instant.now(), reservationId, "guest-1",
            unitId, status, "2026-12-20", "2026-12-23");
    }

    private List<String> readAll(String topic, Duration timeout, Predicate<String> match) {
        var props = KafkaTestUtils.consumerProps("test-" + UUID.randomUUID(), "false", broker);
        props.put("auto.offset.reset", "earliest");
        List<String> found = new ArrayList<>();
        int wanted = topic.endsWith(".DLT") ? 2 : 1;
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(topic));
            long end = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < end && found.size() < wanted) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500)))
                    if (r.value() != null && match.test(r.value())) found.add(r.value());
            }
        }
        return found;
    }

    private static void await(BooleanSupplier condition) {
        long end = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < end) {
            if (condition.getAsBoolean()) return;
            try { Thread.sleep(200); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        }
        fail("La condición no se cumplió en 15 s");
    }
}
