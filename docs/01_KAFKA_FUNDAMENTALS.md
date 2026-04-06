# 📦 Kafka Fundamentals — The Sentinel Guide

> **Goal**: Understand the core building blocks of Apache Kafka using our own `pending-transactions` topic as a running example. No PhD required — just good analogies and real context.

---

## Table of Contents

1. [What is Kafka?](#1-what-is-kafka)
2. [Topics — The Conveyor Belts](#2-topics--the-conveyor-belts)
3. [Partitions — Splitting the Workload](#3-partitions--splitting-the-workload)
4. [Offsets — The Library Bookmark](#4-offsets--the-library-bookmark)
5. [Consumer Groups — The Team of Workers](#5-consumer-groups--the-team-of-workers)
6. [Producers — Who Puts Items on the Belt?](#6-producers--who-puts-items-on-the-belt)
7. [Putting It All Together — Sentinel's Pipeline](#7-putting-it-all-together--sentinels-pipeline)

---

## 1. What is Kafka?

Think of Kafka as a **super-powered post office** that never throws away mail.

- **Producers** drop messages (letters) into Kafka.
- **Consumers** pick up messages and process them.
- Unlike a regular post office, Kafka **keeps every letter for a configurable period** (days, weeks, forever) — so multiple teams can read the same letter independently.

In our Sentinel system:
- The **Transaction Producer** drops credit-card transactions into Kafka.
- The **Fraud Detector** picks them up, checks for suspicious patterns, and raises alerts.
- The **Notification Service** picks up those alerts and shows them to the operations team.

```
  [Transaction Producer]
          │
          ▼
   ┌─────────────┐
   │    KAFKA     │  ← The durable, distributed post office
   │  (Broker)    │
   └──────┬──────┘
          │
    ┌─────┴──────┐
    ▼            ▼
[Fraud        [Notification
 Detector]     Service]
```

---

## 2. Topics — The Conveyor Belts

A **Topic** is a named category or feed to which messages are published.

### 🏭 The Conveyor Belt Analogy

Imagine a factory with multiple conveyor belts:
- **Belt 1** (`pending-transactions`): Carries raw credit-card transactions.
- **Belt 2** (`fraud-alerts`): Carries confirmed fraud alerts.
- **Belt 3** (`pending-transactions.DLT`): The "reject bin" — carries messages that failed processing (Dead Letter Topic).

Each belt carries a specific *type* of item. You wouldn't put raw transactions on the alerts belt — that would be chaos.

### Sentinel's Topics

| Topic Name | Purpose | Producer | Consumer |
|---|---|---|---|
| `pending-transactions` | Raw card transactions | Transaction Producer | Fraud Detector |
| `fraud-alerts` | Confirmed fraud alerts | Fraud Detector | Notification Service |
| `pending-transactions.DLT` | Failed/poisoned messages | Kafka (auto) | Ops team / manual review |

---

## 3. Partitions — Splitting the Workload

Here's where Kafka gets its **superpowers**. A single topic can be split into multiple **Partitions**.

### 📬 The Post Office Analogy

Imagine our post office has one giant inbox for *all* credit card transactions. During a festival sale (like Diwali), millions of transactions pour in. One inbox simply can't handle it.

**Solution**: Split the inbox into **4 labeled slots** (partitions):

```
                  pending-transactions (Topic)
        ┌──────────┬──────────┬──────────┬──────────┐
        │ Partition │ Partition │ Partition │ Partition │
        │    0     │    1     │    2     │    3     │
        └──────────┴──────────┴──────────┴──────────┘
```

Now, transactions are **distributed across partitions** — and multiple workers can process different partitions **in parallel**.

### How Are Messages Assigned to Partitions?

When the Transaction Producer sends a message, it includes a **key**. Kafka uses this key to decide which partition the message goes to:

```
Key = cardId (e.g., "CARD-2047")
Partition = hash("CARD-2047") % numberOfPartitions
```

**Why `cardId` as the key?** Because all transactions for the **same card** must land on the **same partition**. This guarantees **ordering** — we need to see "Bangalore at 2:00 PM" **before** "Delhi at 2:05 PM" to detect impossible travel.

### Scaling With Partitions

| Partitions | Max Parallel Consumers | Throughput |
|---|---|---|
| 1 | 1 | Low |
| 4 | 4 | 4x |
| 12 | 12 | 12x |

> **Rule of thumb**: The number of partitions is your **upper bound** for parallel consumers in a single consumer group.

In Sentinel, our `pending-transactions` topic has **3 partitions** — meaning up to 3 Fraud Detector instances can work in parallel.

---

## 4. Offsets — The Library Bookmark

An **Offset** is a unique, sequential ID for each message within a partition.

### 📖 The Library Bookmark Analogy

Imagine you're reading a very long book (the stream of transactions). You place a **bookmark** at page 47. If you close the book and come back tomorrow, you pick up right where you left off — page 48.

That's exactly what offsets do in Kafka:

```
Partition 0:  [msg-0] [msg-1] [msg-2] [msg-3] [msg-4] [msg-5]
                                        ▲
                                   Consumer's
                                  current offset
                                   (bookmark)
```

- **Offset 0**: First message ever written to this partition.
- **Offset 3**: The consumer has processed messages 0, 1, 2 and is about to read message 3.
- **Committed Offset**: The consumer tells Kafka "I've successfully processed up to offset 2" — this is the **bookmark**.

### What Happens If The Consumer Crashes?

When the consumer restarts, it asks Kafka: "Where was my bookmark?" Kafka responds: "Offset 2." The consumer resumes from offset 3. **No data loss.**

This is why offset management is so critical — and why Sentinel uses **manual acknowledgement** instead of auto-commit. We only commit the offset *after* successfully processing the message and updating Redis.

```
❌ Auto-commit: Bookmark moves forward BEFORE you finish reading the page.
                Risk: crash = skipped pages (lost transactions).

✅ Manual ack:  Bookmark moves forward AFTER you finish reading the page.
                Risk: crash = re-read the last page (duplicate, but no loss).
```

---

## 5. Consumer Groups — The Team of Workers

A **Consumer Group** is a set of consumers that cooperate to consume a topic.

### 👷 The Factory Shift Analogy

Imagine 3 workers on a factory floor, all part of the same team ("fraud-detection-group"). The factory has 3 conveyor belt slots (partitions). Kafka assigns:

```
Consumer Group: fraud-detection-group

  Worker A  ←──── Partition 0
  Worker B  ←──── Partition 1
  Worker C  ←──── Partition 2
```

**Rules**:
- Each partition is consumed by **exactly one** consumer within the group.
- If Worker B crashes, Kafka **rebalances** — Worker A or C picks up Partition 1.
- If a 4th worker joins, one of them will be **idle** (3 partitions, 4 workers).

### Multiple Groups = Multiple Readers

Different consumer groups read the **same topic independently**. Each group maintains its own set of bookmarks (offsets):

```
  pending-transactions (Topic)
        │
        ├──► fraud-detection-group   (reads ALL messages, checks for fraud)
        │         └── offset: 847
        │
        └──► analytics-group         (reads ALL messages, builds dashboards)
                  └── offset: 512   ← slower, but independent
```

This is a core Kafka superpower — **one stream, many readers, zero interference**.

---

## 6. Producers — Who Puts Items on the Belt?

A **Producer** publishes messages to a topic.

### Key Configuration Decisions in Sentinel

| Config | Our Value | Why |
|---|---|---|
| `key.serializer` | `StringSerializer` | `cardId` is a simple string |
| `value.serializer` | `JsonSerializer` | Transaction is a JSON object |
| `acks` | `all` | Wait for ALL replicas to confirm — maximum durability |
| `retries` | `3` | Retry on transient network errors |

### The Producer Flow

```
1. TransactionController receives POST /api/transactions
2. Wraps data into a Transaction record
3. Calls kafkaTemplate.send("pending-transactions", cardId, transaction)
4. Kafka assigns the message to a partition based on hash(cardId)
5. Kafka acknowledges: "Message stored at Partition 1, Offset 247"
```

---

## 7. Putting It All Together — Sentinel's Pipeline

Here's the complete data flow using everything we've learned:

```
┌───────────────────────────────────────────────────────────────────┐
│                     SENTINEL FRAUD PIPELINE                       │
│                                                                   │
│  ┌──────────────┐     ┌─────────────────────────────────────┐    │
│  │  Transaction  │     │    pending-transactions (Topic)      │    │
│  │  Producer     │────▶│  ┌─────┐ ┌─────┐ ┌─────┐          │    │
│  │  (REST +      │     │  │ P-0 │ │ P-1 │ │ P-2 │          │    │
│  │   Scheduler)  │     │  └──┬──┘ └──┬──┘ └──┬──┘          │    │
│  └──────────────┘     └─────┼──────┼──────┼────────────────┘    │
│                              │      │      │                      │
│                              ▼      ▼      ▼                      │
│                     ┌──────────────────────────┐                  │
│                     │   Fraud Detector Service  │                  │
│                     │   (Consumer Group)        │                  │
│                     │                           │                  │
│                     │   1. Read transaction     │     ┌─────────┐ │
│                     │   2. Check Redis for      │◄───▶│  REDIS  │ │
│                     │      last known location  │     │ (State) │ │
│                     │   3. Compute distance     │     └─────────┘ │
│                     │   4. Flag if impossible   │                  │
│                     └───────────┬───────────────┘                  │
│                                 │                                   │
│                    ┌────────────┴────────────┐                     │
│                    │   fraud-alerts (Topic)   │                    │
│                    └────────────┬────────────┘                     │
│                                 │                                   │
│                    ┌────────────▼────────────┐                     │
│                    │  Notification Service    │                    │
│                    │  (Logs alert to console) │                    │
│                    └─────────────────────────┘                     │
└───────────────────────────────────────────────────────────────────┘
```

### The Life of a Single Transaction

1. **Card-2047** swipes at a coffee shop in **Bangalore** → Producer sends to `pending-transactions` with key `CARD-2047`.
2. Kafka routes it to **Partition 1** (based on hash of `CARD-2047`).
3. Fraud Detector's consumer (assigned to Partition 1) picks it up at **Offset 247**.
4. Fraud Detector checks Redis: "Where was CARD-2047 last seen?" → **No record** (first transaction). Stores `{city: Bangalore, time: 2:00 PM}` in Redis.
5. Offset 247 is **committed** (bookmark moved).
6. **5 minutes later**, CARD-2047 swipes in **Delhi** → arrives at Partition 1, Offset 248.
7. Fraud Detector checks Redis: "Last seen in Bangalore at 2:00 PM." Calculates: **1,700 km in 5 minutes = impossible**.
8. Publishes a `FraudAlert` to `fraud-alerts` topic.
9. Notification Service picks up the alert and logs: `🚨 FRAUD DETECTED: CARD-2047 — Bangalore → Delhi in 5 min!`

---

## Quick Reference Card

| Concept | Analogy | One-Liner |
|---|---|---|
| **Topic** | Conveyor belt | A named stream of messages |
| **Partition** | Slots on the belt | Enables parallelism; key-based routing |
| **Offset** | Library bookmark | Sequential ID tracking your read position |
| **Consumer Group** | Team of workers | Distribute partitions among consumers |
| **Producer** | Factory loader | Publishes messages with a key |
| **Broker** | Post office | The Kafka server that stores messages |
| **KRaft** | Self-managing PO | Kafka managing its own metadata (no Zookeeper) |
| **DLT** | Reject bin | Where failed messages go for manual review |

---

> **Next**: [02_INTEGRATION_GUIDE.md](./02_INTEGRATION_GUIDE.md) — How Kafka and Redis work together to detect fraud in real-time.
