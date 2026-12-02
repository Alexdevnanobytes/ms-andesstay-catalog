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

    private final ProcessedEventRepository processed;
    private final AllocationRepository allocations;
    private final CatalogService catalog;

    public ReservationEventHandler(ProcessedEventRepository processed, AllocationRepository allocations, CatalogService catalog) {
        this.processed = processed; this.allocations = allocations; this.catalog = catalog;
    }

    /** Procesa un evento de reserva una sola vez y devuelve el resultado para logs y auditoría. */
    @Transactional
    public String onReservationChanged(String eventId, String eventType, String reservationId) {
        if (processed.existsById(eventId)) return DUPLICATE;
        String outcome = switch (eventType) {
            case "reservation.status.cancelada", "reservation.status.checkout" -> reconcileRelease(reservationId);
            case "reservation.status.confirmada" -> verifyAllocation(reservationId);
            default -> "PROCESADO: sin acción para " + eventType;
        };
        processed.save(new ProcessedEvent(eventId, eventType, reservationId, outcome));
        return outcome;
    }

    private String reconcileRelease(String reservationId) {
        if (catalog.release(reservationId)) {
            log.warn("Reconciliación: la asignación de la reserva {} seguía activa y se liberó por evento", reservationId);
            return "PROCESADO: asignación liberada por reconciliación";
        }
        return "PROCESADO: asignación ya liberada";
    }

    private String verifyAllocation(String reservationId) {
        boolean ok = allocations.findById(reservationId).map(Allocation::isActive).orElse(false);
        if (!ok) log.warn("Inconsistencia: reserva {} confirmada sin asignación activa en catalog", reservationId);
        return ok ? "PROCESADO: asignación activa verificada" : "ADVERTENCIA: confirmada sin asignación activa";
    }
}
