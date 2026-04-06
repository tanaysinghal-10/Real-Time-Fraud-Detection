package com.sentinel.detector.service;

import com.sentinel.detector.model.CardLocationState;
import com.sentinel.detector.model.FraudAlert;
import com.sentinel.detector.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Core fraud detection engine — implements the "Impossible Travel" rule.
 * <p>
 * The Rule:
 * If a credit card transacts in City A, and then in City B shortly after,
 * AND the required travel speed exceeds what's physically possible,
 * then the transaction is flagged as fraudulent.
 * <p>
 * Example:
 *   Card swipes in Bangalore at 2:00 PM
 *   Card swipes in Delhi at 2:05 PM
 *   Distance: ~1,700 km
 *   Required speed: 1,700 km / 0.083 hours = 20,400 km/h
 *   Max realistic speed: 900 km/h (commercial flight)
 *   Verdict: 🚨 FRAUD
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class FraudDetectionService {

    private final LocationVerificationService locationService;
    private final GeoDistanceCalculator geoCalculator;
    private final KafkaTemplate<String, FraudAlert> alertKafkaTemplate;

    @Value("${sentinel.kafka.topic.fraud-alerts}")
    private String fraudAlertsTopic;

    @Value("${sentinel.fraud.max-travel-speed-kmh}")
    private double maxTravelSpeedKmh;

    @Value("${sentinel.fraud.min-time-gap-seconds}")
    private long minTimeGapSeconds;

    /**
     * Evaluate a transaction for fraud.
     * <p>
     * Steps:
     * 1. Check Redis for the card's last known location.
     * 2. If exists, calculate distance and time gap.
     * 3. If required speed > max realistic speed → FRAUD!
     * 4. Update Redis with the current transaction's location.
     *
     * @param transaction The incoming transaction to evaluate
     * @return Optional FraudAlert if fraud is detected
     */
    public Optional<FraudAlert> evaluate(Transaction transaction) {
        log.info("🔎 Evaluating transaction {} for card {} in {}",
                transaction.transactionId().substring(0, 8),
                transaction.cardId(),
                transaction.merchantCity());

        // Step 1: Get last known location from Redis
        var lastLocationOpt = locationService.getLastKnownLocation(transaction.cardId());

        Optional<FraudAlert> alert = Optional.empty();

        if (lastLocationOpt.isPresent()) {
            var lastLocation = lastLocationOpt.get();

            // Step 2: Calculate distance and time gap
            double distanceKm = geoCalculator.calculateDistanceKm(
                    lastLocation.getLastLatitude(), lastLocation.getLastLongitude(),
                    transaction.latitude(), transaction.longitude()
            );

            long timeGapSeconds = Duration.between(
                    lastLocation.getLastTransactionTime(),
                    transaction.timestamp()
            ).getSeconds();

            // Step 3: Only evaluate if time gap is meaningful
            if (timeGapSeconds >= minTimeGapSeconds && distanceKm > 10) {
                double timeGapHours = timeGapSeconds / 3600.0;
                double requiredSpeedKmh = distanceKm / timeGapHours;
                long timeGapMinutes = timeGapSeconds / 60;

                log.info("📊 Card {} — {} → {} | Distance: {} km | Time: {} min | Required speed: {} km/h",
                        transaction.cardId(),
                        lastLocation.getLastCity(),
                        transaction.merchantCity(),
                        Math.round(distanceKm * 10.0) / 10.0,
                        timeGapMinutes,
                        Math.round(requiredSpeedKmh));

                if (requiredSpeedKmh > maxTravelSpeedKmh) {
                    // 🚨 FRAUD DETECTED!
                    String riskLevel = classifyRisk(requiredSpeedKmh);

                    var fraudAlert = new FraudAlert(
                            UUID.randomUUID().toString(),
                            transaction.cardId(),
                            transaction.transactionId(),
                            lastLocation.getLastCity(),
                            transaction.merchantCity(),
                            Math.round(distanceKm * 10.0) / 10.0,
                            timeGapMinutes,
                            Math.round(requiredSpeedKmh),
                            riskLevel,
                            buildReason(lastLocation, transaction, distanceKm, timeGapMinutes),
                            Instant.now()
                    );

                    log.warn("🚨 FRAUD DETECTED for card {} | {} → {} in {} min | Risk: {}",
                            transaction.cardId(),
                            lastLocation.getLastCity(),
                            transaction.merchantCity(),
                            timeGapMinutes,
                            riskLevel);

                    // Publish alert to fraud-alerts topic
                    publishAlert(fraudAlert);
                    alert = Optional.of(fraudAlert);
                } else {
                    log.info("✅ Transaction SAFE for card {} — travel speed {} km/h within limits",
                            transaction.cardId(), Math.round(requiredSpeedKmh));
                }
            } else {
                log.debug("⏭️ Skipping evaluation — time gap {}s or distance {} km too small",
                        timeGapSeconds, Math.round(distanceKm * 10.0) / 10.0);
            }
        } else {
            log.info("🆕 First transaction for card {} — storing initial location in Redis",
                    transaction.cardId());
        }

        // Step 4: Always update Redis with the latest location
        locationService.updateLocation(transaction);

        return alert;
    }

    /**
     * Classify the risk level based on how impossible the travel speed is.
     */
    private String classifyRisk(double requiredSpeedKmh) {
        return switch ((int) (requiredSpeedKmh / maxTravelSpeedKmh)) {
            case 0, 1 -> "HIGH";
            case 2, 3 -> "CRITICAL";
            default   -> "EXTREME";
        };
    }

    /**
     * Build a human-readable reason string for the alert.
     */
    private String buildReason(CardLocationState lastLocation, Transaction txn,
                               double distanceKm, long timeGapMinutes) {
        return String.format(
                "Impossible travel detected: Card %s was in %s and then appeared in %s " +
                "(%.1f km away) within %d minutes. This requires superhuman travel speed.",
                txn.cardId(),
                lastLocation.getLastCity(),
                txn.merchantCity(),
                distanceKm,
                timeGapMinutes
        );
    }

    /**
     * Publish a FraudAlert to the fraud-alerts Kafka topic.
     */
    private void publishAlert(FraudAlert alert) {
        alertKafkaTemplate.send(fraudAlertsTopic, alert.cardId(), alert)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("❌ Failed to publish fraud alert: {}", ex.getMessage());
                    } else {
                        var metadata = result.getRecordMetadata();
                        log.info("📤 Fraud alert published → [Partition {}, Offset {}]",
                                metadata.partition(), metadata.offset());
                    }
                });
    }
}
