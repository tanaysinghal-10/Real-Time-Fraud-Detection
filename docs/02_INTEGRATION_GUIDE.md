# 🔗 Integration Guide — How Kafka & Redis Work Together in Sentinel

> **Goal**: Understand why Sentinel uses *two* different technologies (Kafka and Redis), what each one is responsible for, and how they collaborate to detect fraud in real-time.

---

## Table of Contents

1. [The Two Pillars — Why Not Just One?](#1-the-two-pillars--why-not-just-one)
2. [Kafka's Role — The Durable Conveyor Belt](#2-kafkas-role--the-durable-conveyor-belt)
3. [Redis's Role — The Lightning-Fast Sticky Note](#3-rediss-role--the-lightning-fast-sticky-note)
4. [How They Work Together — The Full Flow](#4-how-they-work-together--the-full-flow)
5. [Deep Dive: Card Location Updates in Redis](#5-deep-dive-card-location-updates-in-redis)
6. [What Happens When Things Fail?](#6-what-happens-when-things-fail)
7. [Comparison Table](#7-comparison-table)

---

## 1. The Two Pillars — Why Not Just One?

A fair question: *"If Kafka can store data, why do we need Redis? And if Redis is fast, why not use it for messaging too?"*

### The Restaurant Analogy

Imagine a busy restaurant:

- **Kafka** = The **order ticket system**. Waiters write orders on tickets and clip them to a rail. The kitchen picks up tickets in order. Tickets are *never thrown away* — if there's a dispute, you can always check the ticket. Multiple kitchens (analytics, billing) can read the same tickets independently.

- **Redis** = The **chef's notepad** on the kitchen wall. It says things like: *"Table 5 is allergic to peanuts"*, *"Table 12 ordered the wine special"*. The chef glances at it *instantly* — no waiting. But you wouldn't use a sticky note to track every order ever placed.

| Kafka | Redis |
|-------|-------|
| Durable message stream | In-memory state store |
| "What happened?" (events) | "What do I know right now?" (state) |
| Retention: hours/days/forever | Retention: as long as needed |
| Latency: 2-10ms | Latency: <1ms |
| Best for: streaming data between services | Best for: fast key-value lookups |

---

## 2. Kafka's Role — The Durable Conveyor Belt

In Sentinel, Kafka handles **all communication between services**:

```
[Transaction Producer] ──► pending-transactions ──► [Fraud Detector]
                                                          │
                                                          ▼
[Notification Service] ◄── fraud-alerts ◄──────── [Fraud Detector]
```

### What Kafka Stores

| Topic | Message Content | Retention |
|-------|-----------------|-----------|
| `pending-transactions` | Full transaction details (card, amount, location, time) | 7 days |
| `fraud-alerts` | Alert with evidence (cities, distance, speed, risk) | 30 days |
| `pending-transactions.DLT` | Failed messages + error metadata | 30 days |

### Why Kafka (Not HTTP/REST)?

| Feature | Kafka | REST API |
|---------|-------|----------|
| **Decoupling** | Producer doesn't need to know who consumes | Producer must know consumer URL |
| **Durability** | Messages survive consumer downtime | Lost if consumer is offline |
| **Replay** | Can re-process historical data | Gone forever |
| **Scaling** | Add consumers to partition automatically | Load balancer needed |
| **Ordering** | Per-partition ordering guaranteed | No guarantees |

---

## 3. Redis's Role — The Lightning-Fast Sticky Note

Redis stores the **current state** of each credit card: *"Where was this card last seen?"*

### The Data Model

```
Redis Key:   "card-location:CARD-2047"
Redis Value: {
    "cardId":              "CARD-2047",
    "lastCity":            "Bangalore",
    "lastLatitude":        12.9352,
    "lastLongitude":       77.6245,
    "lastTransactionTime": "2026-04-05T10:30:00Z"
}
```

### Why Redis (Not PostgreSQL/MySQL)?

The fraud detector checks **every single transaction** against stored state. At scale, that's hundreds or thousands of lookups per second.

| Operation | Redis | PostgreSQL |
|-----------|-------|------------|
| Read latency | **<1ms** | 5-50ms |
| Write latency | **<1ms** | 5-50ms |
| Throughput | 100K+ ops/sec | ~5K ops/sec |
| Scaling | Trivial (cluster mode) | Complex (read replicas) |

For Sentinel, Redis gives us the **sub-millisecond response times** needed to keep up with the Kafka message flow.

### Why Not Store Everything In Redis?

- Redis is **volatile** (data lives in memory). While we use `appendonly yes` for persistence, it's not a durable event log.
- We only need the *latest* state per card — not the full history.
- Kafka is the **source of truth** for all transactions; Redis is a **derived view**.

---

## 4. How They Work Together — The Full Flow

Here's what happens when a single transaction arrives:

```
Step 1: Producer → Kafka
════════════════════════
[Transaction Producer]
    │
    │  POST /api/transactions or @Scheduled
    │  Message Key: "CARD-2047"
    │  Message Value: { cardId: "CARD-2047", city: "Delhi", lat: 28.6, ... }
    │
    ▼
┌──────────────────────────────────┐
│  Kafka: pending-transactions     │
│  Partition 1, Offset 248         │
└──────────────┬───────────────────┘
               │
Step 2: Kafka → Fraud Detector
════════════════════════════════
               │
               ▼
┌──────────────────────────────────┐
│  Fraud Detector Consumer         │
│  onMessage(record, ack)          │
└──────────────┬───────────────────┘
               │
Step 3: Fraud Detector → Redis (READ)
═══════════════════════════════════════
               │
               │  GET "card-location:CARD-2047"
               ▼
          ┌─────────┐
          │  REDIS   │ → Returns: { lastCity: "Bangalore", lastTime: "14:00" }
          └─────────┘
               │
Step 4: Fraud Detector — EVALUATE
══════════════════════════════════
               │
               │  Distance: Bangalore → Delhi = 1,700 km
               │  Time gap: 5 minutes
               │  Required speed: 20,400 km/h
               │  Max allowed: 900 km/h
               │  Verdict: 🚨 FRAUD!
               │
Step 5: Fraud Detector → Redis (WRITE)
═══════════════════════════════════════
               │
               │  SET "card-location:CARD-2047" → { lastCity: "Delhi", lastTime: "14:05" }
               ▼
          ┌─────────┐
          │  REDIS   │ → State updated (whether fraud or not)
          └─────────┘
               │
Step 6: Fraud Detector → Kafka (ALERT)
═══════════════════════════════════════
               │
               │  SEND to "fraud-alerts" → { cardId, previousCity, currentCity, risk, ... }
               ▼
┌──────────────────────────────────┐
│  Kafka: fraud-alerts             │
│  Partition 0, Offset 42          │
└──────────────┬───────────────────┘
               │
Step 7: Kafka → Notification Service
═════════════════════════════════════
               │
               ▼
┌──────────────────────────────────┐
│  Notification Service            │
│  🚨 FRAUD ALERT RECEIVED 🚨      │
│  CARD-2047: Bangalore → Delhi    │
│  in 5 min! Risk: EXTREME         │
└──────────────────────────────────┘
```

---

## 5. Deep Dive: Card Location Updates in Redis

Every time a Kafka message is consumed, the `LocationVerificationService` interacts with Redis in two steps:

### Step A: Read (Before Processing)

```java
// LocationVerificationService.java

public Optional<CardLocationState> getLastKnownLocation(String cardId) {
    var key = "card-location:" + cardId;          // Redis key pattern
    var state = redisTemplate.opsForValue().get(key);  // GET command → <1ms
    return Optional.ofNullable(state);
}
```

**What happens in Redis:**
```
127.0.0.1:6379> GET card-location:CARD-2047
"{\"cardId\":\"CARD-2047\",\"lastCity\":\"Bangalore\",\"lastLatitude\":12.9352,
  \"lastLongitude\":77.6245,\"lastTransactionTime\":\"2026-04-05T14:00:00Z\"}"
```

### Step B: Write (After Processing)

```java
// LocationVerificationService.java

public void updateLocation(Transaction transaction) {
    var key = "card-location:" + transaction.cardId();
    var state = new CardLocationState(
        transaction.cardId(),
        transaction.merchantCity(),     // "Delhi"
        transaction.latitude(),         // 28.6004
        transaction.longitude(),        // 77.2270
        transaction.timestamp()         // now
    );
    redisTemplate.opsForValue().set(key, state);  // SET command → <1ms
}
```

**What happens in Redis:**
```
127.0.0.1:6379> SET card-location:CARD-2047 "{\"cardId\":\"CARD-2047\",\"lastCity\":\"Delhi\",...}"
OK
```

### Important: We Always Update — Even for Fraud

Whether the transaction is legitimate or fraudulent, we **always** update the card's location in Redis. Why?

- If the card was genuinely stolen, the thief will keep transacting — we need to track their new location.
- If it was a false positive (the cardholder actually took a flight), we don't want to keep flagging every subsequent transaction.

---

## 6. What Happens When Things Fail?

### Scenario 1: Redis Is Down

| What Happens | Impact | Mitigation |
|---|---|---|
| Redis `GET` throws `RedisConnectionException` | Can't check last location | Transaction processing fails → Spring retries 3x → DLT |
| Redis `SET` throws `RedisConnectionException` | Can't update state | Same as above |

**Result**: Messages pile up in the DLT. When Redis recovers, an operator can replay DLT messages.

### Scenario 2: Kafka Is Down

| What Happens | Impact | Mitigation |
|---|---|---|
| Producer can't send | Transactions aren't recorded | REST endpoint returns 500; Scheduler logs errors |
| Consumer can't consume | Fraud detection pauses | When Kafka recovers, consumer resumes from last committed offset |

**Key Insight**: Kafka's offset tracking means **no messages are lost** — the consumer simply picks up where it left off.

### Scenario 3: Fraud Detector Crashes Mid-Processing

| What Happens | Impact | Mitigation |
|---|---|---|
| Message consumed but not ack'd | Offset not committed | On restart, message is re-delivered (at-least-once) |
| Redis was updated but ack failed | State is ahead of offset | Duplicate processing on restart — safe because our fraud check is idempotent |

---

## 7. Comparison Table

| Aspect | Kafka | Redis |
|--------|-------|-------|
| **What it stores** | Event stream (transactions, alerts) | Current state (last card location) |
| **Data lifetime** | Days to forever | Until updated/evicted |
| **Access pattern** | Append + sequential read | Random read/write by key |
| **Latency** | 2-10ms (publish/consume) | <1ms (get/set) |
| **Durability** | Replicated on disk | In-memory with optional AOF |
| **Ordering** | Guaranteed per partition | N/A |
| **Scaling** | Add partitions + consumers | Redis Cluster |
| **Analogy** | Order ticket rail | Chef's notepad |
| **Role in Sentinel** | **Communication backbone** | **State cache** |

---

> **Next**: [03_INTERVIEW_PREP.md](./03_INTERVIEW_PREP.md) — SDE-2 interview questions with detailed answers based on this code.
