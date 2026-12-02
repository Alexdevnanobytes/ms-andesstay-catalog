package cl.andesstay.catalog.messaging.kafka;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Contrato del evento que Catalog publica en el tópico catalog-events (clave = unitId, así los
 * eventos de una misma unidad quedan ordenados en una partición). Reservations lo consume.
 * ms-andesstay-reservations mantiene una copia de esta clase; el acuerdo es el JSON versionado.
 *
 * eventType:
 * - unit.created / unit.updated / unit.deactivated: cambios de la ficha de la unidad.
 * - unit.allocated / unit.released: la unidad se ocupó o liberó para una reserva (reservationId presente).
 */
public record CatalogEvent(
    @NotBlank String eventId,
    @Positive int schemaVersion,
    @NotBlank @Pattern(regexp = "unit\\.(created|updated|deactivated|allocated|released)") String eventType,
    // Siempre texto ISO-8601 UTC (2026-12-02T18:00:00Z), sin importar el ObjectMapper de cada cliente.
    @NotNull @JsonFormat(shape = JsonFormat.Shape.STRING, timezone = "UTC") Instant occurredAt,
    @NotBlank String unitId,
    @NotBlank String code,
    @NotBlank String unitType,
    @NotNull BigDecimal nightlyRate,
    boolean active,
    String reservationId
) {
    public static final int SCHEMA_VERSION = 1;
    public static final String CREATED = "unit.created";
    public static final String UPDATED = "unit.updated";
    public static final String DEACTIVATED = "unit.deactivated";
    public static final String ALLOCATED = "unit.allocated";
    public static final String RELEASED = "unit.released";
}
