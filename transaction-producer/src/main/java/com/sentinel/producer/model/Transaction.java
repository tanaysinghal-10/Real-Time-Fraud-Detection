package com.sentinel.producer.model;

import com.fasterxml.jackson.annotation.JsonFormat;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Represents a single credit card transaction.
 * <p>
 * Using a Java Record (Java 17+) — immutable, concise, and perfect for DTOs.
 * Think of this as a "shipping label" on the conveyor belt: it carries all
 * the information about who bought what, where, and when.
 *
 * @param transactionId Unique ID for this transaction (UUID)
 * @param cardId        The card number (e.g., "CARD-2047")
 * @param amount        Transaction amount in INR
 * @param merchantName  Name of the merchant (e.g., "Starbucks Koramangala")
 * @param merchantCity  City where the transaction occurred
 * @param latitude      GPS latitude of the merchant
 * @param longitude     GPS longitude of the merchant
 * @param timestamp     When the transaction happened (UTC)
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
