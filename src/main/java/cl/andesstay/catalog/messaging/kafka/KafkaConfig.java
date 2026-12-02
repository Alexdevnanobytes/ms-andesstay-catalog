package cl.andesstay.catalog.messaging.kafka;

import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Configuración Kafka de Catalog.
 *
 * Spring Boot crea ProducerFactory, KafkaTemplate y ConsumerFactory desde spring.kafka.* (application.yml).
 * Esta clase agrega:
 * - La DLT del tópico que se consume (reservation-events.DLT), con las mismas particiones para conservar
 *   la partición de origen.
 * - El manejo de errores de los consumidores: 3 reintentos con backoff exponencial (0,5 s, 1 s, 2 s) y
 *   luego publicación en la DLT. Los mensajes inválidos (InvalidEventException) y los JSON corruptos
 *   (DeserializationException) no se reintentan: no van a mejorar.
 */
@Configuration
@EnableConfigurationProperties(KafkaTopicsProperties.class)
public class KafkaConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Bean
    @ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
    KafkaAdmin.NewTopics deadLetterTopics(KafkaTopicsProperties topics) {
        return new KafkaAdmin.NewTopics(deadLetterTopic(topics.deadLetterTopic(topics.reservationTopic()), topics));
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaProperties properties, KafkaTemplate<Object, Object> jsonTemplate,
                                          KafkaTopicsProperties topics, RecentEvents recent) {
        // Los JSON corruptos llegan a la DLT como bytes originales: necesitan un productor de byte[].
        KafkaTemplate<String, byte[]> bytesTemplate = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
            properties.buildProducerProperties(null), new StringSerializer(), new ByteArraySerializer()));
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate);
        templates.put(Object.class, jsonTemplate);

        DeadLetterPublishingRecoverer toDlt = new DeadLetterPublishingRecoverer(templates,
            (record, ex) -> new TopicPartition(topics.deadLetterTopic(record.topic()), record.partition()));
        ConsumerRecordRecoverer recoverer = (record, ex) -> {
            log.error("Kafka: mensaje {}-{}@{} key={} enviado a {} tras agotar reintentos: {}", record.topic(),
                record.partition(), record.offset(), record.key(), topics.deadLetterTopic(record.topic()), ex.getMessage());
            recent.failed(record, ex);
            toDlt.accept(record, ex);
        };

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(500);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(4000);
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(InvalidEventException.class);
        return handler;
    }

    private static NewTopic deadLetterTopic(String name, KafkaTopicsProperties topics) {
        short replicas = topics.dltReplicationFactor();
        return TopicBuilder.name(name)
            .partitions(topics.dltPartitions())
            .replicas(replicas)
            .config(TopicConfig.RETENTION_MS_CONFIG, "1209600000") // 14 días para diagnosticar
            .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
            .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, String.valueOf(Math.min(2, replicas)))
            .build();
    }
}
