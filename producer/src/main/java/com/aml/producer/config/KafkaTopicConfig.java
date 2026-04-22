package com.aml.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares Kafka topics that the producer owns. Spring Kafka's
 * {@code KafkaAdmin} picks up any {@link NewTopic} bean and creates
 * the topic on broker startup if it does not already exist, so no
 * manual {@code kafka-topics.sh} invocation is required.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${aml.kafka.topic.transactions}")
    private String transactionsTopic;

    @Bean
    public NewTopic transactionsTopic() {
        return TopicBuilder.name(transactionsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
