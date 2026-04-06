package com.sentinel.detector.model;

import java.io.Serializable;
import java.time.Instant;

/**
 * Represents the last known state of a credit card — stored in Redis.
 * <p>
 * Every time a card transacts, we update this record in Redis.
 * On the next transaction, we compare the new location/time against
 * this stored state to detect impossible travel.
 */
public class CardLocationState implements Serializable {

    private String cardId;
    private String lastCity;
    private double lastLatitude;
    private double lastLongitude;
    private Instant lastTransactionTime;

    // ── Constructors ───────────────────────────────────────────────────────

    public CardLocationState() {
        // Default constructor for Jackson/Redis deserialization
    }

    public CardLocationState(String cardId, String lastCity,
                             double lastLatitude, double lastLongitude,
                             Instant lastTransactionTime) {
        this.cardId = cardId;
        this.lastCity = lastCity;
        this.lastLatitude = lastLatitude;
        this.lastLongitude = lastLongitude;
        this.lastTransactionTime = lastTransactionTime;
    }

    // ── Getters & Setters ──────────────────────────────────────────────────

    public String getCardId() { return cardId; }
    public void setCardId(String cardId) { this.cardId = cardId; }

    public String getLastCity() { return lastCity; }
    public void setLastCity(String lastCity) { this.lastCity = lastCity; }

    public double getLastLatitude() { return lastLatitude; }
    public void setLastLatitude(double lastLatitude) { this.lastLatitude = lastLatitude; }

    public double getLastLongitude() { return lastLongitude; }
    public void setLastLongitude(double lastLongitude) { this.lastLongitude = lastLongitude; }

    public Instant getLastTransactionTime() { return lastTransactionTime; }
    public void setLastTransactionTime(Instant lastTransactionTime) { this.lastTransactionTime = lastTransactionTime; }

    @Override
    public String toString() {
        return "CardLocationState{" +
                "cardId='" + cardId + '\'' +
                ", lastCity='" + lastCity + '\'' +
                ", lastLat=" + lastLatitude +
                ", lastLng=" + lastLongitude +
                ", lastTxnTime=" + lastTransactionTime +
                '}';
    }
}
