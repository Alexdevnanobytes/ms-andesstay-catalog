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
    @DefaultValue("true") boolean enabled,
    @NotBlank String reservationTopic,
    @NotBlank String catalogTopic,
    @NotBlank String consumerGroup,
    @DefaultValue("3") @Min(1) int dltPartitions,
    @DefaultValue("3") @Min(1) short dltReplicationFactor
) {
    public String deadLetterTopic(String topic) { return topic + ".DLT"; }
}
