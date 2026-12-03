// =====================================================================================================
// ReservationEvent · ms-andesstay-catalog
// ROL KAFKA: DTO TIPADO / CONTRATO del tópico "reservation-events" (versión 1) que este servicio CONSUME.
//            El JsonDeserializer convierte cada mensaje a esta clase (tipo por defecto configurado en
//            spring.json.value.default.type) y EventValidator revisa sus anotaciones.
//            Es una copia del DTO de ms-andesstay-reservations: el acuerdo es el JSON versionado.
// EJEMPLO   : src/test/resources/contracts/reservation-event.v1.json
// =====================================================================================================
package cl.andesstay.catalog.messaging.kafka;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import java.time.Instant;

/**
 * Copia en Catalog del contrato que ms-andesstay-reservations publica en el tópico reservation-events
 * (clave = reservationId). Catalog lo consume; el acuerdo entre ambos servicios es el JSON versionado.
 *
 * eventId identifica de forma única este evento, mientras que reservationId identifica la
 * reserva de negocio. schemaVersion permite evolucionar el formato y occurredAt registra el
 * momento en que el backend construyó el evento. Los demás campos entregan al consumidor el
 * contexto básico de la reserva sin obligarlo a consultar inmediatamente la base de datos.
 *
 * eventType: reservation.created o reservation.status.&lt;estado en minúsculas&gt;
 * (por ejemplo reservation.status.confirmada). Las fechas viajan como texto ISO-8601 (yyyy-MM-dd).
 */
public record ReservationEvent(
    @NotBlank String eventId,                 // id único -> idempotencia (as_catalog_processed_events)
    @Positive int schemaVersion,              // versión del contrato (hoy 1)
    @NotBlank @Pattern(regexp = "reservation\\.(created|status\\.[a-z_]+)") String eventType,
    // Siempre texto ISO-8601 UTC (2026-12-02T18:00:00Z), sin importar el ObjectMapper de cada cliente.
    @NotNull @JsonFormat(shape = JsonFormat.Shape.STRING, timezone = "UTC") Instant occurredAt,
    @NotBlank String reservationId,           // también es la CLAVE del mensaje Kafka
    @NotBlank String guestId,
    @NotBlank String unitId,
    @NotBlank String status,
    @NotBlank @Pattern(regexp = "\\d{4}-\\d{2}-\\d{2}") String checkIn,
    @NotBlank @Pattern(regexp = "\\d{4}-\\d{2}-\\d{2}") String checkOut
) {
    /** Versión actual del contrato. Se incrementa solo ante cambios incompatibles. */
    public static final int SCHEMA_VERSION = 1;
    public static final String CREATED = "reservation.created";
    public static final String STATUS_PREFIX = "reservation.status.";
}
