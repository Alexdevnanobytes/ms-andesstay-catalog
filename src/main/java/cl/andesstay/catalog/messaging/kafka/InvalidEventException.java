// =====================================================================================================
// InvalidEventException · ms-andesstay-catalog
// ROL KAFKA: ERROR "NO REINTENTABLE". KafkaConfig la registra con addNotRetryableExceptions: un mensaje
//            que no cumple el contrato no va a mejorar al reintentarlo, así que va directo a la DLT.
// =====================================================================================================
package cl.andesstay.catalog.messaging.kafka;

/** Mensaje que no cumple el contrato. No se reintenta: va directo a la DLT. */
public class InvalidEventException extends RuntimeException {
    public InvalidEventException(String message) { super(message); }
}
