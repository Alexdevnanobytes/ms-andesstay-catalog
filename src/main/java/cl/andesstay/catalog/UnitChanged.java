// =====================================================================================================
// UnitChanged · ms-andesstay-catalog
// ROL KAFKA: EVENTO DE DOMINIO (interno, no viaja por la red). Separa el negocio de la mensajería:
//            CatalogService lo publica con ApplicationEventPublisher y no sabe quién lo escucha.
//            Lo escucha KafkaCatalogPublisher después del commit (AFTER_COMMIT).
// =====================================================================================================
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
    // Tipos de evento de catalog-events.
    public static final String CREATED = "unit.created";
    public static final String UPDATED = "unit.updated";
    public static final String DEACTIVATED = "unit.deactivated";
    public static final String ALLOCATED = "unit.allocated";
    public static final String RELEASED = "unit.released";

    // -------------------------------------------------------------------------------------------------
    // [CREAR] Foto de la unidad con un eventId nuevo (UUID) y la hora actual.
    // reservationId solo se envía en unit.allocated / unit.released (null en los demás).
    // -------------------------------------------------------------------------------------------------
    public static UnitChanged of(Unit u, String eventType, String reservationId) {
        return new UnitChanged(UUID.randomUUID().toString(), Instant.now(), eventType, u.getId(), u.getCode(),
            u.getType().name(), u.getNightlyRate(), u.isActive(), reservationId);
    }
}
