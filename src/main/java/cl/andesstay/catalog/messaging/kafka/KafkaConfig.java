package cl.andesstay.catalog.messaging.kafka;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Punto de entrada de la configuración Kafka de Catalog.
 *
 * Spring Boot crea el ProducerFactory, el KafkaTemplate y el ConsumerFactory a partir de
 * spring.kafka.* (application.yml): serializadores JSON, acks=all, idempotencia, compresión,
 * ErrorHandlingDeserializer y commit manual por registro. Esta clase registra los nombres de
 * tópicos; el productor, los consumidores y el manejo de errores viven en este mismo paquete.
 */
@Configuration
@EnableConfigurationProperties(KafkaTopicsProperties.class)
public class KafkaConfig { }
