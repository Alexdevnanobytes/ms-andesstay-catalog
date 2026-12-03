// =====================================================================================================
// ReservationEventHandler · ms-andesstay-catalog
// ROL KAFKA: LÓGICA DE NEGOCIO que se ejecuta al CONSUMIR reservation-events. No conoce Kafka: la llama
//            ReservationEventListener con datos simples (eventId, eventType, reservationId).
// QUÉ HACE : 1) descarta eventos repetidos (idempotencia por eventId);
//            2) cancelada/checkout -> libera la asignación si quedó activa (reconciliación);
//               confirmada -> verifica que la asignación exista;
//            3) guarda el eventId como procesado en la MISMA transacción que el efecto.
// =====================================================================================================
package cl.andesstay.catalog;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Lógica de negocio que reacciona a los eventos de reservas. No conoce Kafka: el listener de mensajería
 * valida el mensaje y llama a este servicio con datos simples.
 *
 * Reconciliación: reservations libera la unidad por REST al cancelar o hacer checkout. Si esa llamada
 * falló (red, catalog caído), la asignación quedaría ocupada para siempre. Al recibir
 * reservation.status.cancelada o .checkout, catalog libera la asignación si sigue activa (operación
 * idempotente). Al recibir .confirmada verifica que la asignación exista y avisa si no.
 */
@Service
public class ReservationEventHandler {
    private static final Logger log = LoggerFactory.getLogger(ReservationEventHandler.class);
    public static final String DUPLICATE = "DUPLICADO";

    private final ProcessedEventRepository processed;   // tabla as_catalog_processed_events
    private final AllocationRepository allocations;
    private final CatalogService catalog;

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public ReservationEventHandler(ProcessedEventRepository processed, AllocationRepository allocations, CatalogService catalog) {
        this.processed = processed; this.allocations = allocations; this.catalog = catalog;
    }

    // -------------------------------------------------------------------------------------------------
    // [REACCIONAR] Un evento de reserva, una sola vez. Devuelve el resultado para el log y la auditoría.
    // @Transactional: el efecto y el registro del eventId se guardan juntos; si algo falla se deshace
    //   todo y Kafka reintenta el mensaje completo.
    // -------------------------------------------------------------------------------------------------
    /** Procesa un evento de reserva una sola vez y devuelve el resultado para logs y auditoría. */
    @Transactional
    public String onReservationChanged(String eventId, String eventType, String reservationId) {
        // 1) Idempotencia: Kafka entrega "al menos una vez"; si este eventId ya se procesó, no se repite.
        if (processed.existsById(eventId)) return DUPLICATE;
        // 2) Decidir la reacción según el tipo de evento.
        String outcome = switch (eventType) {
            case "reservation.status.cancelada", "reservation.status.checkout" -> reconcileRelease(reservationId);
            case "reservation.status.confirmada" -> verifyAllocation(reservationId);
            default -> "PROCESADO: sin acción para " + eventType;
        };
        // 3) Marcar el evento como procesado (misma transacción que el efecto).
        processed.save(new ProcessedEvent(eventId, eventType, reservationId, outcome));
        return outcome;
    }

    // -------------------------------------------------------------------------------------------------
    // [RECONCILIAR] Reserva cancelada o con checkout: la unidad debe quedar libre.
    // Normalmente reservations ya la liberó por REST; si esa llamada falló, se libera aquí.
    // catalog.release() es idempotente: devuelve false si no había nada que liberar.
    // -------------------------------------------------------------------------------------------------
    private String reconcileRelease(String reservationId) {
        if (catalog.release(reservationId)) {
            log.warn("Reconciliación: la asignación de la reserva {} seguía activa y se liberó por evento", reservationId);
            return "PROCESADO: asignación liberada por reconciliación";
        }
        return "PROCESADO: asignación ya liberada";
    }

    // -------------------------------------------------------------------------------------------------
    // [VERIFICAR] Reserva confirmada: debe existir una asignación activa en catalog.
    // Si no existe, solo se registra la inconsistencia (no se corrige automáticamente).
    // -------------------------------------------------------------------------------------------------
    private String verifyAllocation(String reservationId) {
        boolean ok = allocations.findById(reservationId).map(Allocation::isActive).orElse(false);
        if (!ok) log.warn("Inconsistencia: reserva {} confirmada sin asignación activa en catalog", reservationId);
        return ok ? "PROCESADO: asignación activa verificada" : "ADVERTENCIA: confirmada sin asignación activa";
    }
}
