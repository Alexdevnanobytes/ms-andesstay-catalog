package cl.andesstay.catalog.messaging.kafka;

/** Mensaje que no cumple el contrato. No se reintenta: va directo a la DLT. */
public class InvalidEventException extends RuntimeException {
    public InvalidEventException(String message) { super(message); }
}
