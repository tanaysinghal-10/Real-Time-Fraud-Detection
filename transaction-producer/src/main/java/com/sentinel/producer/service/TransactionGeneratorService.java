package com.sentinel.producer.service;

import com.sentinel.producer.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.Random;
import java.util.UUID;

/**
 * Generates mock credit card transactions at a configurable interval
 * and publishes them to the Kafka "pending-transactions" topic.
 * <p>
 * Think of this as the "factory loader" — it places items (transactions)
 * onto the conveyor belt (Kafka topic) at regular intervals.
 */
@Slf4j
@Service
@RequiredArgsConstructor
@ConditionalOnProperty(name = "sentinel.scheduler.enabled", havingValue = "true")
public class TransactionGeneratorService {

    private final KafkaTemplate<String, Transaction> kafkaTemplate;

    @Value("${sentinel.kafka.topic.transactions}")
    private String transactionsTopic;

    private final Random random = new Random();

    // ── Known Cities with GPS Coordinates ──────────────────────────────────
    // These simulate real-world merchant locations across India.

    private record CityLocation(String city, String merchant, double lat, double lng) {}

    private static final List<CityLocation> CITY_LOCATIONS = List.of(
            new CityLocation("Bangalore", "Starbucks Koramangala",       12.9352,  77.6245),
            new CityLocation("Bangalore", "Flipkart HQ Cafeteria",      12.9279,  77.6271),
            new CityLocation("Delhi",     "Khan Market Book Store",      28.6004,  77.2270),
            new CityLocation("Delhi",     "Connaught Place McDonald's",  28.6315,  77.2167),
            new CityLocation("Mumbai",    "Bandra Linking Road Mall",    19.0596,  72.8295),
            new CityLocation("Mumbai",    "Juhu Beach Snack Stall",      19.0883,  72.8263),
            new CityLocation("Chennai",   "Phoenix MarketCity",          12.9925,  80.2147),
            new CityLocation("Chennai",   "Marina Beach Vendor",         13.0499,  80.2824),
            new CityLocation("Hyderabad", "HITEC City Food Court",       17.4474,  78.3762),
            new CityLocation("Hyderabad", "Charminar Bazaar",            17.3616,  78.4747)
    );

    // ── Simulated Card Pool ────────────────────────────────────────────────
    private static final List<String> CARD_IDS = List.of(
            "CARD-2047", "CARD-3891", "CARD-5512", "CARD-7764", "CARD-9900"
    );

    /**
     * Runs every N milliseconds (configured via sentinel.scheduler.rate-ms).
     * Generates a random transaction and publishes it to Kafka.
     */
    @Scheduled(fixedRateString = "${sentinel.scheduler.rate-ms}")
    public void generateTransaction() {
        var card = CARD_IDS.get(random.nextInt(CARD_IDS.size()));
        var location = CITY_LOCATIONS.get(random.nextInt(CITY_LOCATIONS.size()));
        var amount = BigDecimal.valueOf(random.nextDouble() * 50_000 + 100)
                .setScale(2, RoundingMode.HALF_UP);

        var txn = new Transaction(
                UUID.randomUUID().toString(),
                card,
                amount,
                location.merchant(),
                location.city(),
                location.lat(),
                location.lng(),
                Instant.now()
        );

        kafkaTemplate.send(transactionsTopic, txn.cardId(), txn)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("❌ Failed to send transaction {}: {}", txn.transactionId(), ex.getMessage());
                    } else {
                        var metadata = result.getRecordMetadata();
                        log.info("📤 Sent txn {} | Card: {} | City: {} | ₹{} → [Partition {}, Offset {}]",
                                txn.transactionId().substring(0, 8),
                                txn.cardId(),
                                txn.merchantCity(),
                                txn.amount(),
                                metadata.partition(),
                                metadata.offset());
                    }
                });
    }
}
