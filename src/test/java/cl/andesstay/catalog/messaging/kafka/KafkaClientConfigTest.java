package cl.andesstay.catalog.messaging.kafka;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

/**
 * Carga la configuración Kafka real de application.yml (solo Kafka, sin base de datos ni RabbitMQ)
 * contra un broker embebido y comprueba productor y consumidor de punta a punta.
 */
@SpringBootTest(classes = {KafkaAutoConfiguration.class, JacksonAutoConfiguration.class, KafkaConfig.class, RecentEvents.class},
    properties = {"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}", "andesstay.kafka.dlt-replication-factor=1"})
@EmbeddedKafka(partitions = 3, topics = {"reservation-events", "catalog-events"})
class KafkaClientConfigTest {
    @Autowired KafkaTemplate<String, Object> template;
    @Autowired ConsumerFactory<String, Object> consumerFactory;
    @Autowired KafkaTopicsProperties topics;

    @Test void bindsTopicNamesAndGroup() {
        assertEquals("reservation-events", topics.reservationTopic());
        assertEquals("catalog-events", topics.catalogTopic());
        assertEquals("andesstay-catalog-group", topics.consumerGroup());
        assertEquals("reservation-events.DLT", topics.deadLetterTopic(topics.reservationTopic()));
    }

    @Test void producerIsReliable() {
        Map<String, Object> cfg = template.getProducerFactory().getConfigurationProperties();
        assertEquals("all", cfg.get(ProducerConfig.ACKS_CONFIG));
        assertEquals("true", String.valueOf(cfg.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)));
        assertEquals("lz4", cfg.get(ProducerConfig.COMPRESSION_TYPE_CONFIG));
    }

    @Test void reservationEventIsConsumedAsTypedDto() throws Exception {
        ReservationEvent sent = new ReservationEvent(UUID.randomUUID().toString(), 1, ReservationEvent.CREATED,
            Instant.parse("2026-12-02T18:00:00Z"), "res-42", "guest-1", "unit-1", "CREADA", "2026-12-20", "2026-12-23");
        template.send(topics.reservationTopic(), sent.reservationId(), sent).get();

        try (Consumer<String, Object> consumer = consumerFactory.createConsumer("test-reservations", null)) {
            consumer.subscribe(java.util.List.of(topics.reservationTopic()));
            ConsumerRecord<String, Object> record = KafkaTestUtils.getSingleRecord(consumer, topics.reservationTopic());
            assertEquals("res-42", record.key());
            assertInstanceOf(ReservationEvent.class, record.value());
            assertEquals(sent, record.value());
            assertFalse(record.headers().headers("__TypeId__").iterator().hasNext(), "sin cabeceras de tipo Java");
        }
    }

    @Test void catalogEventIsPublishedWithUnitKey() throws Exception {
        CatalogEvent event = new CatalogEvent(UUID.randomUUID().toString(), 1, CatalogEvent.UPDATED,
            Instant.now(), "unit-1", "C-01", "CABANA", new BigDecimal("85000.00"), true, null);
        var result = template.send(topics.catalogTopic(), event.unitId(), event).get();
        assertEquals("unit-1", result.getProducerRecord().key());
        assertTrue(result.getRecordMetadata().offset() >= 0);
    }
}
