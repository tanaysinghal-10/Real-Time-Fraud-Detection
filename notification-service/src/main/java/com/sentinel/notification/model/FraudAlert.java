package com.sentinel.notification.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.time.Instant;

/**
 * Fraud alert received from the Fraud Detector Service via Kafka.
 * Mirrors the FraudAlert record published by the detector.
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
