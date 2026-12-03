// =====================================================================================================
// KafkaTopicsProperties · ms-andesstay-catalog
// ROL KAFKA: CONFIGURACIÓN PROPIA (prefijo andesstay.kafka en application.yml). Nombres de tópicos,
//            consumer group, interruptor enabled y tamaño de la DLT, todo desde variables de entorno
//            (KAFKA_RESERVATION_TOPIC, KAFKA_CATALOG_TOPIC, KAFKA_CATALOG_GROUP, KAFKA_ENABLED...).
//            @Validated hace que la app no arranque si falta un nombre obligatorio.
// =====================================================================================================
package cl.andesstay.catalog.messaging.kafka;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * Configuración Kafka propia de AndesStay (prefijo andesstay.kafka en application.yml).
 *
 * Los tópicos de negocio los crea la infraestructura (auto.create.topics.enable=false en los brokers).
 * La aplicación solo declara la DLT ("&lt;tópico&gt;.DLT") del tópico que consume, porque es parte de su
 * propio manejo de errores. enabled=false apaga productores y consumidores (pruebas sin broker).
 */
@Validated
@ConfigurationProperties(prefix = "andesstay.kafka")
public record KafkaTopicsProperties(
    @DefaultValue("true") boolean enabled,          // false = sin productor ni consumidor
    @NotBlank String reservationTopic,              // lo que CONSUME: reservation-events
    @NotBlank String catalogTopic,                  // donde PUBLICA: catalog-events
    @NotBlank String consumerGroup,                 // andesstay-catalog-group
    @DefaultValue("3") @Min(1) int dltPartitions,   // igual que el tópico de origen
    @DefaultValue("3") @Min(1) short dltReplicationFactor
) {
    // Nombre de la DLT de un tópico: reservation-events -> reservation-events.DLT
    public String deadLetterTopic(String topic) { return topic + ".DLT"; }
}
