package cl.andesstay.catalog.messaging.kafka;

import static org.junit.jupiter.api.Assertions.*;

import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.JacksonUtils;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Verifica el contrato JSON v1 de los dos tópicos con el mismo ObjectMapper que usan
 * JsonSerializer/JsonDeserializer de Spring Kafka, y las reglas de validación de los DTO.
 */
class EventContractTest {
    private final ObjectMapper mapper = JacksonUtils.enhancedObjectMapper();
    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test void reservationEventFixtureMatchesDto() throws IOException {
        ReservationEvent event = read("/contracts/reservation-event.v1.json", ReservationEvent.class);
        assertEquals(ReservationEvent.SCHEMA_VERSION, event.schemaVersion());
        assertEquals("reservation.status.confirmada", event.eventType());
        assertEquals(Instant.parse("2026-12-02T18:00:00Z"), event.occurredAt());
        assertTrue(validator.validate(event).isEmpty());
    }

    @Test void catalogEventFixtureMatchesDto() throws IOException {
        CatalogEvent event = read("/contracts/catalog-event.v1.json", CatalogEvent.class);
        assertEquals("unit.deactivated", event.eventType());
        assertEquals(0, new BigDecimal("85000").compareTo(event.nightlyRate()));
        assertFalse(event.active());
        assertNull(event.reservationId());
        assertTrue(validator.validate(event).isEmpty());
    }

    @Test void serializedReservationEventKeepsIsoDatesAndNoJavaTypeInfo() throws IOException {
        ReservationEvent event = read("/contracts/reservation-event.v1.json", ReservationEvent.class);
        String json = mapper.writeValueAsString(event);
        assertTrue(json.contains("\"occurredAt\":\"2026-12-02T18:00:00Z\""), json);
        assertFalse(json.contains("cl.andesstay"), json);
    }

    @Test void invalidEventsAreRejected() {
        ReservationEvent badType = new ReservationEvent("e1", 1, "reserva.creada", Instant.now(),
            "r1", "g1", "u1", "CREADA", "2026-12-20", "2026-12-23");
        ReservationEvent missingIds = new ReservationEvent("", 0, "reservation.created", null,
            null, "g1", "u1", "CREADA", "20-12-2026", "2026-12-23");
        CatalogEvent badCatalog = new CatalogEvent("e2", 1, "unit.renamed", Instant.now(),
            "u1", "C-01", "CABANA", null, true, null);

        assertEquals(1, validator.validate(badType).size());
        assertEquals(5, validator.validate(missingIds).size());
        assertEquals(2, validator.validate(badCatalog).size());
    }

    private <T> T read(String resource, Class<T> type) throws IOException {
        try (InputStream in = getClass().getResourceAsStream(resource)) {
            return mapper.readValue(in, type);
        }
    }
}
