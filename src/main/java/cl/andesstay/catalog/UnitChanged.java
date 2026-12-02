package cl.andesstay.catalog;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Evento de dominio: "una unidad cambió" (ficha, desactivación u ocupación).
 *
 * CatalogService lo publica con ApplicationEventPublisher sin conocer Kafka. El adaptador de mensajería
 * lo escucha después del commit y lo traduce al contrato CatalogEvent del tópico catalog-events.
 * reservationId solo viene en unit.allocated y unit.released.
 */
public record UnitChanged(
    String eventId,
    Instant occurredAt,
    String eventType,
    String unitId,
    String code,
    String unitType,
    BigDecimal nightlyRate,
    boolean active,
    String reservationId
) {
    public static final String CREATED = "unit.created";
    public static final String UPDATED = "unit.updated";
    public static final String DEACTIVATED = "unit.deactivated";
    public static final String ALLOCATED = "unit.allocated";
    public static final String RELEASED = "unit.released";

    public static UnitChanged of(Unit u, String eventType, String reservationId) {
        return new UnitChanged(UUID.randomUUID().toString(), Instant.now(), eventType, u.getId(), u.getCode(),
            u.getType().name(), u.getNightlyRate(), u.isActive(), reservationId);
    }
}
