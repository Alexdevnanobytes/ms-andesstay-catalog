package cl.andesstay.catalog.messaging.kafka;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Nombres de tópicos y grupo de consumo (prefijo andesstay.kafka en application.yml).
 * Los tópicos los crea la infraestructura (auto.create.topics.enable=false en los brokers),
 * así que la aplicación solo necesita conocer sus nombres. La DLT de cada tópico es "&lt;tópico&gt;.DLT".
 */
@Validated
@ConfigurationProperties(prefix = "andesstay.kafka")
public record KafkaTopicsProperties(
    @NotBlank String reservationTopic,
    @NotBlank String catalogTopic,
    @NotBlank String consumerGroup
) {
    public String deadLetterTopic(String topic) { return topic + ".DLT"; }
}
