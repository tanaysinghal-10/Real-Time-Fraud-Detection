# 🎯 Interview Prep — SDE-2 Kafka & System Design Questions

> **Goal**: 15 interview-ready questions with detailed answers — all grounded in the Sentinel Fraud Detection codebase. No generic textbook answers; every response references *our actual code*.

---

## Table of Contents

| # | Question | Difficulty |
|---|----------|------------|
| 1 | What is a Consumer Group and why does it matter? | ⭐⭐ |
| 2 | How do you handle Consumer Rebalancing? | ⭐⭐⭐ |
| 3 | What is Idempotency in Kafka? | ⭐⭐⭐ |
| 4 | How do you handle a consumer crash without losing data? | ⭐⭐⭐ |
| 5 | What is a Dead Letter Topic and when should you use one? | ⭐⭐⭐ |
| 6 | Why use `cardId` as the Kafka message key? | ⭐⭐ |
| 7 | Explain `acks=all` — what does it guarantee? | ⭐⭐ |
| 8 | What's the difference between auto-commit and manual ack? | ⭐⭐⭐ |
| 9 | How does KRaft differ from Zookeeper-based Kafka? | ⭐⭐ |
| 10 | How would you scale the Fraud Detector? | ⭐⭐⭐ |
| 11 | Why use Redis instead of a database for state? | ⭐⭐ |
| 12 | What happens if Redis goes down? | ⭐⭐⭐ |
| 13 | What is Backpressure and how do you handle it? | ⭐⭐⭐⭐ |
| 14 | How would you implement Exactly-Once semantics? | ⭐⭐⭐⭐ |
| 15 | Design a system to detect fraud across millions of cards | ⭐⭐⭐⭐ |

---

## Q1: What is a Consumer Group and why does it matter?

**Short Answer**: A Consumer Group is a set of consumers that cooperate to consume a topic. Kafka distributes partitions among them so each message is processed by exactly one consumer in the group.

**In Our Code** (`TransactionConsumer.java`):

```java
@KafkaListener(
    topics = "${sentinel.kafka.topic.transactions}",
    groupId = "${spring.kafka.consumer.group-id}"    // "fraud-detection-group"
)
```

```yaml
# application.yml (fraud-detector)
spring.kafka.consumer.group-id: fraud-detection-group
```

**Detailed Answer**:

Our `pending-transactions` topic has **3 partitions**. When we set `groupId = "fraud-detection-group"`, Kafka ensures:

- If we start **1 instance** of Fraud Detector → it consumes all 3 partitions.
- If we start **3 instances** → each gets 1 partition (perfect parallelism).
- If we start **4 instances** → one sits idle (more consumers than partitions).

Meanwhile, the `notification-group` is a *separate* consumer group that reads the `fraud-alerts` topic independently — it maintains its own offsets.

**Key Insight**: Consumer groups enable both **load balancing** (within a group) and **fan-out** (across groups).

---

## Q2: How do you handle Consumer Rebalancing?

**Short Answer**: Rebalancing occurs when consumers join/leave a group. Kafka reassigns partitions. You handle it by ensuring your consumer commits offsets *after* processing (not before).

**What Triggers a Rebalance?**

| Event | What Happens |
|-------|-------------|
| New consumer joins the group | Partitions redistributed |
| Consumer crashes / heartbeat timeout | Dead consumer's partitions reassigned |
| New partitions added to topic | Partitions redistributed |
| Consumer calls `unsubscribe()` | Partitions reassigned to remaining consumers |

**In Our Code**:

We use **manual acknowledgment** to protect against rebalancing issues:

```java
// TransactionConsumer.java
acknowledgment.acknowledge();  // Only called AFTER successful processing
```

```yaml
# application.yml
spring.kafka.consumer.enable-auto-commit: false
spring.kafka.listener.ack-mode: manual
```

**The Danger**: If we used auto-commit, offsets would be committed *before* processing completes. During a rebalance, the new consumer would skip those uncommitted messages → **data loss**.

**Advanced**: For even finer control, you can implement `ConsumerRebalanceListener` to flush Redis state or finish in-flight processing before partitions are revoked.

---

## Q3: What is Idempotency in Kafka?

**Short Answer**: Idempotency means processing the same message multiple times produces the same result. Kafka provides **idempotent producers** (no duplicate writes) and consumers should be designed for **at-least-once** delivery.

**Producer Idempotency**: By setting `enable.idempotence=true`, Kafka assigns a sequence number to each message. If a retry causes a duplicate send, the broker detects and deduplicates it.

**Consumer Idempotency — Why It Matters For Us**:

In Sentinel, if the Fraud Detector crashes after updating Redis but *before* committing the offset:

```
1. Consumer reads Offset 247 (Bangalore transaction)
2. Updates Redis: lastCity = "Bangalore"    ✅
3. Commits offset 247                       ❌ CRASH!
4. Consumer restarts → re-reads Offset 247
5. Updates Redis: lastCity = "Bangalore"    ✅ (same result — idempotent!)
```

Our fraud check is naturally idempotent because:
- Redis `SET` is idempotent — setting the same value twice has no side effect.
- The fraud evaluation is a pure comparison — it doesn't mutate external state beyond Redis.

**Non-Idempotent Example (DANGER)**: If our notification service sent an email for each alert, duplicate processing would send duplicate emails. Solution: Track processed `alertId`s in Redis.

---

## Q4: How do you handle a consumer crash without losing data?

**Short Answer**: Manual offset commitment + at-least-once delivery semantics.

**In Our Code**:

```java
// TransactionConsumer.java
try {
    var alertOpt = fraudDetectionService.evaluate(transaction);
    acknowledgment.acknowledge();  // ✅ Only after SUCCESS
} catch (Exception e) {
    throw e;  // ❌ Let error handler retry → DLT
}
```

**The Lifecycle**:

```
Normal flow:
  Read → Process → Ack → ✅ Offset committed → Next message

Crash during processing:
  Read → Process (CRASH!) → No ack → Offset NOT committed
  → Restart → Kafka re-delivers from last committed offset → No data loss 🎉

Crash after Redis but before ack:
  Read → Process ✅ → Redis updated ✅ → Ack (CRASH!)
  → Restart → Message re-delivered → Processed again (idempotent) → Ack ✅
```

**Key Configuration**:

```yaml
spring.kafka.consumer.enable-auto-commit: false   # We control the bookmark
spring.kafka.listener.ack-mode: manual             # Must call ack() explicitly
spring.kafka.consumer.auto-offset-reset: earliest  # Start from beginning if no offset
```

---

## Q5: What is a Dead Letter Topic and when should you use one?

**Short Answer**: A DLT is a special topic where messages that fail processing (after retries) are sent for manual inspection. It's the "reject bin" of the Kafka pipeline.

**In Our Code** (`KafkaConsumerConfig.java`):

```java
@Bean
public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
        KafkaTemplate<String, Object> kafkaTemplate) {
    return new DeadLetterPublishingRecoverer(kafkaTemplate,
        (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
}

@Bean
public CommonErrorHandler errorHandler(DeadLetterPublishingRecoverer recoverer) {
    return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
    // 3 retries, 1 second apart → then DLT
}
```

**When to use a DLT**:

| Scenario | Use DLT? | Why? |
|----------|----------|------|
| Malformed JSON (deserialization error) | ✅ Yes | Retrying won't fix bad data |
| Redis temporarily down | ⚠️ Maybe | Better to use longer backoff and retry |
| Business logic exception (NPE) | ✅ Yes | Bug in code — needs manual review |
| Network timeout (transient) | ❌ No | Retry will likely succeed |

**What's in the DLT message?** The original message + error headers:
- `kafka_dlt-exception-fqcn`: Exception class name
- `kafka_dlt-exception-message`: Error message
- `kafka_dlt-original-topic`: Where it came from

---

## Q6: Why use `cardId` as the Kafka message key?

**Short Answer**: To guarantee that all transactions for the same card land on the same partition, preserving **ordering**.

**In Our Code** (`TransactionGeneratorService.java`):

```java
kafkaTemplate.send(transactionsTopic, txn.cardId(), txn);
//                                     ↑ MESSAGE KEY
```

**Why Ordering Matters**:

```
Without cardId key (random partition assignment):
  Partition 0: [CARD-2047 Delhi 2:05]
  Partition 1: [CARD-2047 Bangalore 2:00]   ← WRONG ORDER!
  → Fraud detector might see Delhi BEFORE Bangalore
  → Could miss the fraud or produce false positives

With cardId key:
  Partition 1: [CARD-2047 Bangalore 2:00] [CARD-2047 Delhi 2:05]  ← CORRECT ORDER
  → Fraud detector sees Bangalore first, then Delhi → detects fraud ✅
```

**The Tradeoff**: All transactions for CARD-2047 go to one partition, so they're processed by one consumer thread. This limits parallelism per card, but that's exactly what we want for correctness.

---

## Q7: Explain `acks=all` — what does it guarantee?

**Short Answer**: `acks=all` means the producer waits until **all in-sync replicas** have acknowledged the message. It's the strongest durability guarantee.

**The Three Modes**:

| `acks` | Wait For | Durability | Latency |
|--------|----------|------------|---------|
| `0` | Nothing (fire & forget) | ❌ Messages may be lost | Fastest |
| `1` | Leader broker only | ⚠️ Lost if leader crashes before replication | Medium |
| `all` | All in-sync replicas | ✅ Maximum durability | Slowest |

**In Our Code**:

```yaml
# application.yml (transaction-producer)
spring.kafka.producer.acks: all
```

**Why We Use It**: Credit card transactions are financial data — we cannot afford to lose a single message. The latency cost (~5-10ms extra) is acceptable.

**In Production**: Combine with `min.insync.replicas=2` and `replication.factor=3` for maximum safety. Our dev setup uses `replicas=1` since it's a single broker.

---

## Q8: What's the difference between auto-commit and manual ack?

**Short Answer**: Auto-commit periodically commits offsets regardless of processing status. Manual ack lets you commit only after successful processing.

```
Auto-commit (enable.auto.commit=true):
  ┌──── Kafka commits offset every 5 seconds ────┐
  │                                                │
  Read msg → Start processing ──── COMMIT ──── Continue processing
                                    ↑
                             What if processing fails
                             AFTER commit? → Data loss!

Manual ack (enable.auto.commit=false):
  Read msg → Process → Success → acknowledge() → COMMIT
                     → Failure → throw → Retry → DLT
```

**In Our Code**:

```yaml
spring.kafka.consumer.enable-auto-commit: false
spring.kafka.listener.ack-mode: manual
```

```java
// TransactionConsumer.java
acknowledgment.acknowledge();  // Explicit, controlled commit
```

**Rule of Thumb**: Always use manual ack for:
- Financial transactions
- Anything that has side effects (updating databases, sending notifications)
- Systems where data loss is unacceptable

---

## Q9: How does KRaft differ from Zookeeper-based Kafka?

**Short Answer**: KRaft eliminates the dependency on Zookeeper by having Kafka manage its own metadata. Simpler deployment, faster controller failover.

**In Our Docker Compose**:

```yaml
kafka:
  image: apache/kafka:3.7.0
  environment:
    KAFKA_PROCESS_ROLES: broker,controller    # Combined mode
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
```

**Comparison**:

| Aspect | Zookeeper Mode | KRaft Mode |
|--------|---------------|------------|
| Components | Kafka + Zookeeper (2 systems) | Kafka only (1 system) |
| Container count | 2+ | 1 |
| Controller failover | Slow (10-30s) | Fast (<5s) |
| Partition limit | ~200K (Zookeeper bottleneck) | Millions |
| Configuration | Complex (two systems to tune) | Simpler |
| Status | Deprecated (Kafka 4.0) | Recommended |

**Why It Matters for Interviews**: Shows you're aware of current Kafka evolution and can make informed infrastructure decisions.

---

## Q10: How would you scale the Fraud Detector?

**Short Answer**: Increase partitions + deploy more consumer instances. Our architecture is already designed for horizontal scaling.

**Scaling Strategy**:

```
Current: 3 partitions, 1 Fraud Detector instance (3 threads)
Scaled:  12 partitions, 4 Fraud Detector instances (3 threads each)
```

**Steps**:

| Action | How | Config Change |
|--------|-----|--------------|
| Add partitions | `kafka-topics.sh --alter --partitions 12` | Topic config |
| Deploy more instances | Run more copies of `fraud-detector.jar` | None — same `group-id` auto-distributes |
| Scale Redis reads | Redis Cluster or read replicas | `spring.data.redis.cluster.nodes` |
| Increase concurrency | More threads per instance | `spring.kafka.listener.concurrency: 6` |

**Important Caveats**:

1. **Partitions can only increase, never decrease** — plan ahead.
2. **Increasing partitions triggers rebalancing** — brief processing pause.
3. **Key distribution**: If some cards are much more active, those partitions will be "hotter". Consider prefixing keys with a shard identifier.

---

## Q11: Why use Redis instead of a database for state?

**Short Answer**: We need sub-millisecond lookups on every single transaction. Databases are 10-50x slower and add unnecessary complexity for simple key-value state.

**The Numbers**:

```
Processing 1,000 transactions/second:
  With Redis:      1,000 × 0.5ms = 0.5 seconds of Redis time
  With PostgreSQL: 1,000 × 20ms  = 20 seconds of DB time ← Can't keep up!
```

**Our Redis Data Model**:

```
Key:   "card-location:CARD-2047"    (String)
Value: {                             (JSON)
    "cardId": "CARD-2047",
    "lastCity": "Bangalore",
    "lastLatitude": 12.9352,
    "lastLongitude": 77.6245,
    "lastTransactionTime": "2026-04-05T14:00:00Z"
}
```

**Why This Works**: We only need the *latest* state per card. We're not doing joins, aggregations, or complex queries — just `GET` and `SET`.

---

## Q12: What happens if Redis goes down?

**Short Answer**: The Fraud Detector's processing fails, Spring retries 3 times, then sends the message to the DLT. When Redis recovers, messages are replayed from the DLT.

**The Cascade**:

```
1. Consumer reads message from Kafka
2. Calls locationService.getLastKnownLocation(cardId)
3. Redis is DOWN → RedisConnectionException
4. Exception bubbles up to TransactionConsumer
5. Spring's DefaultErrorHandler catches it
6. Retry 1 (after 1s)... Redis still down
7. Retry 2 (after 1s)... Redis still down
8. Retry 3 (after 1s)... Redis still down
9. DeadLetterPublishingRecoverer sends to "pending-transactions.DLT"
10. Consumer moves to next message
```

**Recovery Plan**:
1. Fix Redis
2. Consume messages from `pending-transactions.DLT`
3. Reprocess them through the fraud detector

**Production Enhancement**: Use a circuit breaker (Resilience4j) to fail fast instead of waiting for 3 timeouts per message.

---

## Q13: What is Backpressure and how do you handle it?

**Short Answer**: Backpressure occurs when the consumer can't process messages as fast as they arrive. In Kafka, this is naturally handled — the consumer pulls messages at its own pace.

**Kafka's Natural Backpressure**:

Unlike push-based systems (WebSockets, RabbitMQ), Kafka uses a **pull model**:

```
Push model:  Broker → PUSH → Consumer (overwhelmed!)
Pull model:  Consumer → PULL → Broker (at its own pace) ✅
```

The consumer calls `poll()` and controls how many messages it receives via:

```yaml
spring.kafka.consumer.properties:
  max.poll.records: 500          # Max messages per poll batch
  max.poll.interval.ms: 300000   # Max time between polls before rebalance
```

**Symptoms of Backpressure**:

| Symptom | Cause | Fix |
|---------|-------|-----|
| Consumer lag increasing | Processing too slow | Add partitions + consumers |
| `max.poll.interval.ms` exceeded | Single message takes too long | Reduce `max.poll.records` |
| Kafka disk filling up | Producer outpaces all consumers | Increase retention, add consumers |

**In Sentinel**: Our `concurrency: 3` setting means 3 threads process messages in parallel. If lag grows, we can deploy more Fraud Detector instances.

---

## Q14: How would you implement Exactly-Once semantics?

**Short Answer**: Use Kafka Transactions (idempotent producer + transactional consumer) to guarantee that each message is processed exactly once, even during failures.

**The Three Delivery Guarantees**:

| Guarantee | Meaning | How |
|-----------|---------|-----|
| At-most-once | Message may be lost, never duplicated | Auto-commit offsets before processing |
| At-least-once | Message never lost, may be duplicated | **Manual ack after processing (our approach)** |
| Exactly-once | Message processed exactly once | Kafka transactions |

**Our Current Approach (At-Least-Once)**:

```java
// We acknowledge AFTER processing — safe but may duplicate on crash
acknowledgment.acknowledge();
```

**Upgrading to Exactly-Once**:

```yaml
# Producer config
spring.kafka.producer:
  transaction-id-prefix: sentinel-txn-
  properties:
    enable.idempotence: true

# Consumer config
spring.kafka.consumer:
  isolation.level: read_committed
```

```java
// Transactional producer — atomic read-process-write
@Transactional
public void processAndForward(Transaction txn) {
    var alert = evaluate(txn);
    if (alert.isPresent()) {
        kafkaTemplate.send("fraud-alerts", alert.get());
    }
    // Offset commit + alert publish happen atomically
}
```

**Tradeoff**: Exactly-once adds latency (~10-30ms overhead per transaction batch). For Sentinel, at-least-once with idempotent processing is sufficient and faster.

---

## Q15: Design a system to detect fraud across millions of cards

**This is a system design question** — interviewers want to see how you scale the architecture.

**Requirements at Scale**:
- 10 million active cards
- 50,000 transactions/second peak
- <100ms end-to-end latency
- 99.9% availability

**Architecture**:

```
                        ┌───────────────────────┐
                        │   API Gateway /        │
                        │   Load Balancer         │
                        └───────────┬───────────┘
                                    │
                     ┌──────────────┴──────────────┐
                     │      Transaction Producers    │
                     │      (10 instances)            │
                     └──────────────┬──────────────┘
                                    │
               ┌────────────────────┴────────────────────┐
               │     Kafka Cluster (3 brokers)            │
               │     pending-transactions (50 partitions) │
               └────────────────────┬────────────────────┘
                                    │
               ┌────────────────────┴────────────────────┐
               │     Fraud Detectors (50 instances)       │
               │     fraud-detection-group                │
               └────────────────────┬────────────────────┘
                                    │
                         ┌──────────┴──────────┐
                         │                      │
                    ┌────┴────┐           ┌─────┴─────┐
                    │ Redis    │           │  Kafka     │
                    │ Cluster  │           │  fraud-    │
                    │ (6 nodes)│           │  alerts    │
                    └─────────┘           └─────┬─────┘
                                                │
                                    ┌───────────┴───────────┐
                                    │  Notification Service   │
                                    │  (5 instances)          │
                                    └─────────────────────────┘
```

**Key Design Decisions**:

| Decision | Reasoning |
|----------|-----------|
| 50 partitions | 50K TPS / 1K TPS per consumer = 50 consumers needed |
| Redis Cluster | 10M keys × ~200 bytes = ~2GB — fits in memory; cluster for throughput |
| 3 Kafka brokers | Replication factor 3 for durability |
| Separate consumer groups | Fraud detection and analytics can process independently |
| Partitioning by cardId | Ordering guarantee per card; even distribution across partitions |

**Monitoring**: Use Kafka Consumer Lag (Burrow), Redis `INFO` stats, and Prometheus/Grafana for dashboards.

---

## Bonus: Quick-Fire Questions

| Question | One-Line Answer |
|----------|-----------------|
| What is ISR? | In-Sync Replicas — the set of brokers that are fully caught up with the leader |
| What is a Log Segment? | Physical file on disk where Kafka stores messages (default 1GB) |
| What is Compaction? | Kafka keeps only the latest value per key — like a snapshot |
| Consumer Lag? | The difference between the latest offset and the consumer's committed offset |
| What is `session.timeout.ms`? | How long before Kafka considers a consumer dead (default 10s) |
| What triggers a rebalance? | Consumer join/leave, heartbeat timeout, partition count change |
| What is a Sticky Assignor? | Minimizes partition movements during rebalance — better than round-robin |

---

> **Next**: [04_STEP_BY_STEP_WALKTHROUGH.md](./04_STEP_BY_STEP_WALKTHROUGH.md) — Run the complete fraud detection pipeline end-to-end.
