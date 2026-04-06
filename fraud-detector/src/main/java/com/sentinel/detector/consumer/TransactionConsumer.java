package com.sentinel.detector.consumer;

import com.sentinel.detector.model.Transaction;
import com.sentinel.detector.service.FraudDetectionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for the "pending-transactions" topic.
 * <p>
 * This is where messages arrive from the conveyor belt (Kafka)
 * and are handed off to the fraud detection engine.
 * <p>
 * Key design decisions:
 * - Uses ConcurrentMessageListenerContainer (via the `concurrency` property
 *   in application.yml) for parallel processing across partitions.
 * - Manual acknowledgment: we only commit the offset AFTER successful processing.
 *   This prevents data loss if the consumer crashes mid-processing.
 * - Dead Letter Topic: if processing fails after 3 retries, the message
 *   is forwarded to "pending-transactions.DLT" (handled by KafkaConsumerConfig).
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class TransactionConsumer {

    private final FraudDetectionService fraudDetectionService;

    /**
     * Consumes transactions from the "pending-transactions" topic.
     * <p>
     * The containerFactory uses ConcurrentMessageListenerContainer with
     * concurrency=3 (configured in application.yml), meaning up to 3 threads
     * process messages from different partitions simultaneously.
     *
     * @param record         The Kafka record containing the transaction
     * @param acknowledgment Manual ack handle — call ack() only after successful processing
     */
    @KafkaListener(
            topics = "${sentinel.kafka.topic.transactions}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void onMessage(ConsumerRecord<String, Transaction> record,
                          Acknowledgment acknowledgment) {

        var transaction = record.value();

        log.info("📥 Received transaction {} | Card: {} | City: {} | Partition: {} | Offset: {}",
                transaction.transactionId().substring(0, 8),
                transaction.cardId(),
                transaction.merchantCity(),
                record.partition(),
                record.offset());

        try {
            // Delegate to the fraud detection engine
            var alertOpt = fraudDetectionService.evaluate(transaction);

            alertOpt.ifPresent(alert ->
                    log.warn("🚨 Alert generated: {} → {} → {} | Risk: {}",
                            alert.cardId(),
                            alert.previousCity(),
                            alert.currentCity(),
                            alert.riskLevel())
            );

            // ✅ Successfully processed — commit the offset (move the "bookmark")
            acknowledgment.acknowledge();
            log.debug("✅ Offset {} committed for partition {}", record.offset(), record.partition());

        } catch (Exception e) {
            // ❌ Let the error handler deal with this (retry → DLT)
            log.error("❌ Failed to process transaction {}: {}",
                    transaction.transactionId(), e.getMessage());
            throw e; // Re-throw so Spring's error handler can retry/DLT
        }
    }
}
