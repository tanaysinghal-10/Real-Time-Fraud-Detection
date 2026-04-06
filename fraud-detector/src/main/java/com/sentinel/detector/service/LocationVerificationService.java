package com.sentinel.detector.service;

import com.sentinel.detector.model.CardLocationState;
import com.sentinel.detector.model.Transaction;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;

/**
 * Manages card location state in Redis.
 * <p>
 * Redis Key Pattern: "card-location:{cardId}"
 * Example:           "card-location:CARD-2047"
 * <p>
 * Operations:
 * 1. GET — Retrieve the card's last known location.
 * 2. SET — Update the card's location after every transaction.
 * <p>
 * Why Redis instead of a database?
 * - We check EVERY transaction (~hundreds/second in production).
 * - Redis responds in <1ms; a database would take 5-50ms.
 * - This is "hot" state — frequently read and written, short-lived.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class LocationVerificationService {

    private final RedisTemplate<String, CardLocationState> redisTemplate;

    private static final String KEY_PREFIX = "card-location:";

    /**
     * Get the last known location state for a card.
     *
     * @param cardId The card identifier
     * @return Optional containing the state, or empty if this is the card's first transaction
     */
    public Optional<CardLocationState> getLastKnownLocation(String cardId) {
        var key = KEY_PREFIX + cardId;
        var state = redisTemplate.opsForValue().get(key);

        if (state != null) {
            log.debug("🔍 Redis HIT for {} → Last seen in {} at {}",
                    cardId, state.getLastCity(), state.getLastTransactionTime());
        } else {
            log.debug("🔍 Redis MISS for {} → First transaction for this card", cardId);
        }

        return Optional.ofNullable(state);
    }

    /**
     * Update the card's last known location in Redis.
     * Called after every transaction (whether fraudulent or not).
     *
     * @param transaction The current transaction
     */
    public void updateLocation(Transaction transaction) {
        var key = KEY_PREFIX + transaction.cardId();
        var state = new CardLocationState(
                transaction.cardId(),
                transaction.merchantCity(),
                transaction.latitude(),
                transaction.longitude(),
                transaction.timestamp()
        );

        redisTemplate.opsForValue().set(key, state);
        log.debug("📍 Redis UPDATED: {} → {} at {}", transaction.cardId(),
                transaction.merchantCity(), transaction.timestamp());
    }
}
