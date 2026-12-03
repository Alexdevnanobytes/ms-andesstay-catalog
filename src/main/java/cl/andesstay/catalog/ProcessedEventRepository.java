// =====================================================================================================
// ProcessedEventRepository · ms-andesstay-catalog
// ROL KAFKA: IDEMPOTENCIA. Acceso a as_catalog_processed_events. ReservationEventHandler usa
//            existsById(eventId) para detectar duplicados y save() para registrar lo procesado.
// =====================================================================================================
package cl.andesstay.catalog;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> { }
