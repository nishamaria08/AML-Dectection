package com.aml.alert.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka configuration for the alert consumer.
 *
 * <p>Declaring the {@code aml-alerts} topic as a bean here ensures it
 * exists before the consumer tries to subscribe, even if the Flink job
 * has not yet published its first alert. This guards against a race
 * condition on cold starts where the consumer starts before the topic
 * is created by the producer side.
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${aml.kafka.topic.alerts}")
    private String alertsTopic;

    @Bean
    public NewTopic alertsTopic() {
        return TopicBuilder.name(alertsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
