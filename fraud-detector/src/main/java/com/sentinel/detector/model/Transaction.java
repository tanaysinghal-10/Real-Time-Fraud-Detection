package com.sentinel.detector.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Incoming transaction from the Kafka pipeline — mirrors the producer's record.
 */
public record Transaction(
        String transactionId,
        String cardId,
        BigDecimal amount,
        String merchantName,
        String merchantCity,
        double latitude,
        double longitude,
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        Instant timestamp
) {
}
