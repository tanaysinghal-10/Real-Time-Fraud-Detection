package com.sentinel.detector.config;

import com.sentinel.detector.model.FraudAlert;
import com.sentinel.detector.model.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Kafka consumer configuration with Dead Letter Topic (DLT) strategy.
 * <p>
 * DLT Analogy — "The Reject Bin":
 * On a factory conveyor belt, if a product is damaged and can't be processed,
 * you don't throw it away — you put it in a reject bin for inspection.
 * That's exactly what a DLT does for Kafka messages.
 * <p>
 * Flow:
 * 1. Consumer picks up a message from "pending-transactions".
 * 2. Processing fails (e.g., bad data, Redis timeout).
 * 3. Spring retries 3 times (1 second apart).
 * 4. After 3 failures → message is published to "pending-transactions.DLT".
 * 5. An operator can later inspect and replay DLT messages.
 */
@Slf4j
@Configuration
public class KafkaConsumerConfig {

    /**
     * Dead Letter Publishing Recoverer — sends failed messages to the DLT topic.
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, Object> kafkaTemplate) {
        return new DeadLetterPublishingRecoverer(kafkaTemplate,
                (ConsumerRecord<?, ?> record, Exception ex) -> {
                    log.error("💀 Sending message to DLT — Topic: {}, Partition: {}, Offset: {}, Error: {}",
                            record.topic(), record.partition(), record.offset(), ex.getMessage());
                    return new org.apache.kafka.common.TopicPartition(
                            record.topic() + ".DLT", record.partition());
                });
    }

    /**
     * Error handler with retry policy:
     * - 3 retry attempts
     * - 1 second between retries
     * - After exhaustion → forward to DLT
     */
    @Bean
    public CommonErrorHandler errorHandler(DeadLetterPublishingRecoverer recoverer) {
        // FixedBackOff(intervalMs, maxAttempts)
        // 3 retries, 1 second apart
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
    }

    /**
     * Create the fraud-alerts topic.
     */
    @Bean
    public NewTopic fraudAlertsTopic() {
        return TopicBuilder.name("fraud-alerts")
                .partitions(3)
                .replicas(1)
                .build();
    }

    /**
     * Create the DLT topic for failed transaction messages.
     */
    @Bean
    public NewTopic deadLetterTopic() {
        return TopicBuilder.name("pending-transactions.DLT")
                .partitions(3)
                .replicas(1)
                .build();
    }
}
