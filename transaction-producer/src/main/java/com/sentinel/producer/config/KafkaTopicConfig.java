package com.sentinel.producer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Kafka topic configuration — ensures our topics exist on startup.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${sentinel.kafka.topic.transactions}")
    private String transactionsTopic;

    /**
     * Creates the "pending-transactions" topic with 3 partitions.
     * 3 partitions = up to 3 parallel consumers in the fraud-detection group.
     */
    @Bean
    public NewTopic pendingTransactionsTopic() {
        return TopicBuilder.name(transactionsTopic)
                .partitions(3)
                .replicas(1)     // Single broker in dev
                .build();
    }
}
