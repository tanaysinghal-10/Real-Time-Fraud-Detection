package com.sentinel.detector.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.time.Instant;

/**
 * A confirmed fraud alert — published to the "fraud-alerts" Kafka topic.
 * <p>
 * Contains all the evidence the Notification Service needs to display
 * a meaningful alert to the operations team.
 *
 * @param alertId            Unique alert ID
 * @param cardId             The flagged card
 * @param transactionId      The suspicious transaction that triggered the alert
 * @param previousCity       Where the card was last seen
 * @param currentCity        Where the card just transacted
 * @param distanceKm         Distance between the two cities (km)
 * @param timeGapMinutes     Time elapsed between the two transactions (minutes)
 * @param requiredSpeedKmh   Speed required to cover the distance in the time gap
 * @param riskLevel          HIGH, CRITICAL, etc.
 * @param reason             Human-readable explanation
 * @param detectedAt         When the fraud was detected (UTC)
 */
public record FraudAlert(
        String alertId,
        String cardId,
        String transactionId,
        String previousCity,
        String currentCity,
        double distanceKm,
        long timeGapMinutes,
        double requiredSpeedKmh,
        String riskLevel,
        String reason,
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        Instant detectedAt
) {
}
