# Sentinel Data Inspection Guide: Interrogating Kafka & Redis

When building, testing, or debugging a distributed real-time system like Sentinel, viewing the logs of the applications isn't always enough. You often need to "look inside the pipes" (Kafka) or "check the memory" (Redis) to verify that data is flowing and state is updating exactly as expected.

This guide provides a comprehensive, end-to-end tutorial on how to inspect data natively inside the system's infrastructure using Docker.

---

## 🏗 Prerequisites

Before inspecting data, ensure the Sentinel infrastructure is fully running.

Open a terminal at the project root (`Real-Time fraud detection system`) and verify the containers are up:

```bash
docker-compose ps
```

You should see two containers running and marked as `Up` (or `healthy`):
1. `sentinel-kafka`
2. `sentinel-redis`

If they are not running, start them in detached mode:

```bash
docker-compose up -d
```

---

## 🚇 Part 1: Inspecting Data streaming through Kafka

Kafka acts as the central nervous system connecting our microservices. All transactions and alerts flow through it in real-time. We can use the Kafka CLI scripts bundled inside the Kafka Docker image to peek at this data.

### 1.1 List All Available Topics

First, let's see what topics exist in your Kafka cluster. Topics are automatically created when the `transaction-producer` runs.

**Run the following command:**
```bash
docker exec -it sentinel-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

**Expected Output:**
You should see our core topics:
- `raw-transactions`
- `valid-transactions`
- `fraud-alerts`
(Note: You may also see `__consumer_offsets` which is an internal Kafka topic used to track consumer progress).

---

### 1.2 View Streaming Data in Real-Time

If you have the Sentinel system running and transactions are being actively generated, you can tail the streams in real-time (similar to `tail -f` in Linux).

**To watch all valid transactions:**
```bash
docker exec -it sentinel-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic valid-transactions
```

*This terminal will now hang open, printing new transactions to the screen as soon as they are produced by the producer and validated.*

**To exit:** Press `Ctrl+C`.

---

### 1.3 Read Historical Data (From The Beginning)

If the producer has already stopped, but you want to see the transactions or alerts that were generated previously, you must instruct Kafka to read the topic from the start.

**To read every Fraud Alert ever triggered:**
```bash
docker exec -it sentinel-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fraud-alerts \
  --from-beginning
```

**What you will see:**
A stream of JSON objects representing serialized `FraudAlert` records.

```json
{"alertId":"d94f26b5...","transactionId":"TX123456...","cardId":"card:1234-5678-9012-3456","riskScore":95.5,"fraudReason":"High amount threshold exceeded","timestamp":1700000000000,"status":"NEW"}
```

---

### 1.4 Viewing Keys and Values

By default, the console consumer only prints the *value* of the message payload. In Kafka, messages also have a *key* (used for partitioning, ensuring all transactions for the same card go to the same partition). 

To view both the Key (which is the Card ID) and the Value side-by-side:

```bash
docker exec -it sentinel-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic valid-transactions \
  --from-beginning \
  --property print.key=true \
  --property key.separator=" : "
```

**Expected Output:**
```text
1234-5678-9012-3456 : {"transactionId":"TX-...", "cardId":"1234-5678-9012-3456", "amount":50.0, ...}
```

---

## 🧠 Part 2: Inspecting State Cached in Redis

Redis acts as our fast, short-term memory. Specifically, the `fraud-detector` service uses Redis to cache the *last known location* and *timestamp* of a card to detect "impossible travel" scenarios (e.g., a card swiped in New York and then 5 minutes later in Tokyo).

### 2.1 Enter the Redis CLI

To query Redis, we will open an interactive shell loop (`redis-cli`) directly inside the running container.

**Run:**
```bash
docker exec -it sentinel-redis redis-cli
```

Your terminal prompt will change to: `127.0.0.1:6379>`

---

### 2.2 See All Tracked Cards (Keys)

Let's see which cards the Sentinel system is currently monitoring.

**Inside the Redis CLI prompt, type:**
```redis
KEYS *
```

**Expected Output:**
A list of Redis keys formatted by our Spring app (we use the `card:` prefix).

```text
1) "card:1234-5678-9012-3456"
2) "card:9876-5432-1098-7654"
3) "card:1111-2222-3333-4444"
```

*(Warning: In a real massive production environment, you would use `SCAN` instead of `KEYS *` to avoid locking the database, but `KEYS *` is perfect for local debugging).*

---

### 2.3 View The Stored Data For a Specific Card

Once you have a key from the previous step, you can look at the raw data payload stored within it. Since our Spring backend is configured to use JSON serialization, the values will be human-readable JSON strings.

**Inside the Redis CLI prompt, type:**
*(Replace the key with one from your system)*

```redis
GET "card:1234-5678-9012-3456"
```

**Expected Output:**
You will see the serialized `CardLocationState` object showing the timestamp, latitude, and longitude.

```json
"{\"@class\":\"com.sentinel.detector.model.CardLocationState\",\"cardId\":\"1234-5678-9012-3456\",\"lastTransactionTime\":1712431478120,\"lastLatitude\":40.7128,\"lastLongitude\":-74.0060}"
```

---

### 2.4 Understanding Time-To-Live (TTL)

We only want to store the state temporaily (e.g., maybe we don't care about a transaction from 3 weeks ago for speed-based impossible travel). You can check how many seconds are left before Redis automatically deletes that card's state.

```redis
TTL "card:1234-5678-9012-3456"
```

*If it returns `-1`, it means the key has no expiration (will live forever until overwritten). If it returns a positive number, that is the number of seconds remaining.*

---

### 2.5 Manually Modifying/Deleting State (Simulating Anomalies)

You can use the CLI to mess with the Sentinel system while it is running. 

**Want to trigger an impossible travel alert?** 
Manually update a card's location to the other side of the world:

```redis
SET "card:1234-5678-9012-3456" "{\"@class\":\"com.sentinel.detector.model.CardLocationState\",\"cardId\":\"1234-5678-9012-3456\",\"lastTransactionTime\":1712431478120,\"lastLatitude\":35.6764,\"lastLongitude\":139.6500}"
```
*(Now, the next time the producer generates a transaction for that card, the fraud detector will think the previous transaction happened in Tokyo (35.6764, 139.6500) and will likely fire a high-risk alert).*

**To clear out the Redis cache and start fresh:**
```redis
FLUSHALL
```

### 2.6 Exit the Redis CLI

When you are done inspecting the memory, simply type:

```redis
quit
```

*(You will return to your normal terminal).*

---

## 🎯 Summary Cheatsheet

| Goal | Command |
| :--- | :--- |
| **List Kafka Topics** | `docker exec -it sentinel-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| **Tail Kafka Topic (Live)** | `docker exec -it sentinel-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic valid-transactions` |
| **Dump Topic (History)** | `docker exec -it sentinel-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic fraud-alerts --from-beginning` |
| **Open Redis CLI** | `docker exec -it sentinel-redis redis-cli` |
| **List Redis Keys** | `KEYS *` (Inside redis-cli) |
| **Read Redis Value** | `GET <key_name>` (Inside redis-cli) |
| **Clear Redis DB** | `FLUSHALL` (Inside redis-cli) |
