package com.sentinel.producer.controller;

import com.sentinel.producer.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * REST controller for manually submitting transactions.
 * <p>
 * Use this to trigger specific scenarios (e.g., "impossible travel" tests)
 * by sending two transactions for the same card from different cities.
 * <p>
 * POST /api/transactions
 */
@Slf4j
@RestController
@RequestMapping("/api/transactions")
@RequiredArgsConstructor
public class TransactionController {

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    @Value("${sentinel.kafka.topic.transactions}")
    private String transactionsTopic;

    /**
     * Submit a single transaction to the Kafka pipeline.
     *
     * @param transaction The transaction payload (JSON)
     * @return Confirmation with partition and offset details
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> submitTransaction(@RequestBody Transaction transaction) {

        // Fill in missing fields with defaults
        var txn = new Transaction(
                transaction.transactionId() != null ? transaction.transactionId() : UUID.randomUUID().toString(),
                transaction.cardId(),
                transaction.amount(),
                transaction.merchantName(),
                transaction.merchantCity(),
                transaction.latitude(),
                transaction.longitude(),
                transaction.timestamp() != null ? transaction.timestamp() : Instant.now()
        );

        log.info("📥 Received manual transaction for card {} in {}", txn.cardId(), txn.merchantCity());

        var future = kafkaTemplate.send(transactionsTopic, txn.cardId(), txn);

        try {
            var result = future.get();
            var metadata = result.getRecordMetadata();

            log.info("✅ Published to partition {} at offset {}", metadata.partition(), metadata.offset());

            return ResponseEntity.ok(Map.of(
                    "status", "ACCEPTED",
                    "transactionId", txn.transactionId(),
                    "partition", metadata.partition(),
                    "offset", metadata.offset()
            ));
        } catch (Exception e) {
            log.error("❌ Failed to publish transaction: {}", e.getMessage());
            return ResponseEntity.internalServerError().body(Map.of(
                    "status", "FAILED",
                    "error", e.getMessage()
            ));
        }
    }
}
