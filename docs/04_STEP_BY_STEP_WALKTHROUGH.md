# 🚀 Step-by-Step Walkthrough — Live Fraud Detection Simulation

> **Goal**: Run the complete Sentinel pipeline end-to-end. Watch a fraudulent transaction get detected in real-time.

---

## Prerequisites

| Tool | Version | Check Command |
|------|---------|---------------|
| Java | 17+ | `java -version` |
| Maven | 3.8+ | `mvn -version` |
| Docker Desktop | Latest | `docker --version` |
| curl | Any | `curl --version` |

---

## Scenario: The Impossible Travel

```
Timeline:
  14:00:00  →  Card CARD-2047 buys coffee in BANGALORE (Starbucks Koramangala)
  14:02:00  →  Card CARD-2047 buys a book in DELHI (Khan Market Book Store)

Distance:    ~1,700 km
Time gap:    2 minutes
Required speed: 51,000 km/h (!!!)
Max realistic:  900 km/h (commercial flight)

Verdict: 🚨 IMPOSSIBLE TRAVEL → FRAUD!
```

---

## Step 1: Start Docker Infrastructure

Open a terminal at the project root:

```bash
# Start Kafka (KRaft) and Redis containers
docker compose up -d
```

**Verify everything is running:**

```bash
docker compose ps
```

**Expected output:**
```
NAME              IMAGE                 STATUS                    PORTS
sentinel-kafka    apache/kafka:3.7.0    Up 30 seconds (healthy)  0.0.0.0:9092->9092/tcp
sentinel-redis    redis:7-alpine        Up 30 seconds (healthy)  0.0.0.0:6379->6379/tcp
```

**Wait for Kafka to be fully ready** (~30 seconds):

```bash
# Check Kafka health
docker exec sentinel-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

If this command runs without error, Kafka is ready.

---

## Step 2: Build the Project

```bash
# From the project root directory
mvn clean compile -DskipTests
```

**Expected output:**
```
[INFO] Reactor Summary:
[INFO] Sentinel — Real-Time Fraud Detection System ........... SUCCESS
[INFO] Sentinel — Transaction Producer ....................... SUCCESS
[INFO] Sentinel — Fraud Detector ............................. SUCCESS
[INFO] Sentinel — Notification Service ....................... SUCCESS
[INFO] BUILD SUCCESS
```

---

## Step 3: Start All Three Services

Open **three separate terminals** — one for each service.

### Terminal 1 — Notification Service (start first so it's ready)

```bash
cd notification-service
mvn spring-boot:run
```

**What to look for:**
```
Started NotificationServiceApplication on port 8083
```

### Terminal 2 — Fraud Detector

```bash
cd fraud-detector
mvn spring-boot:run
```

**What to look for:**
```
Started FraudDetectorApplication on port 8082
```

### Terminal 3 — Transaction Producer

> ⚠️ **Important**: The scheduler is enabled by default and will start generating random transactions every 5 seconds. To disable it and use only manual transactions, set `sentinel.scheduler.enabled=false`:

```bash
cd transaction-producer

# Option A: With scheduler enabled (auto-generates transactions)
mvn spring-boot:run

# Option B: Manual only (disable scheduler)
mvn spring-boot:run -Dspring-boot.run.arguments="--sentinel.scheduler.enabled=false"
```

**What to look for:**
```
Started TransactionProducerApplication on port 8081
```

---

## Step 4: Trigger the Fraud Scenario

Open a **fourth terminal** or **Postman** for sending API commands.

### 4a. Send Transaction 1 — Card in Bangalore

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-2047",
    "amount": 450.00,
    "merchantName": "Starbucks Koramangala",
    "merchantCity": "Bangalore",
    "latitude": 12.9352,
    "longitude": 77.6245
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw JSON)**:
```json
{
  "cardId": "CARD-2047",
  "amount": 450.00,
  "merchantName": "Starbucks Koramangala",
  "merchantCity": "Bangalore",
  "latitude": 12.9352,
  "longitude": 77.6245
}
```

**Expected Response:**
```json
{
  "status": "ACCEPTED",
  "transactionId": "a1b2c3d4-...",
  "partition": 1,
  "offset": 0
}
```

**Expected Logs (Fraud Detector — Terminal 2):**
```
📥 Received transaction a1b2c3d4 | Card: CARD-2047 | City: Bangalore | Partition: 1 | Offset: 0
🔎 Evaluating transaction a1b2c3d4 for card CARD-2047 in Bangalore
🔍 Redis MISS for CARD-2047 → First transaction for this card
🆕 First transaction for card CARD-2047 — storing initial location in Redis
📍 Redis UPDATED: CARD-2047 → Bangalore at 2026-04-05T14:00:00Z
✅ Offset 0 committed for partition 1
```

### 4b. Wait ~2 minutes, then send Transaction 2 — Same card in Delhi

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-2047",
    "amount": 1200.00,
    "merchantName": "Khan Market Book Store",
    "merchantCity": "Delhi",
    "latitude": 28.6004,
    "longitude": 77.2270
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw JSON)**:
```json
{
  "cardId": "CARD-2047",
  "amount": 1200.00,
  "merchantName": "Khan Market Book Store",
  "merchantCity": "Delhi",
  "latitude": 28.6004,
  "longitude": 77.2270
}
```

**Expected Response:**
```json
{
  "status": "ACCEPTED",
  "transactionId": "e5f6g7h8-...",
  "partition": 1,
  "offset": 1
}
```

---

## Step 5: Watch the Fraud Detection

### Fraud Detector Logs (Terminal 2):

```
📥 Received transaction e5f6g7h8 | Card: CARD-2047 | City: Delhi | Partition: 1 | Offset: 1
🔎 Evaluating transaction e5f6g7h8 for card CARD-2047 in Delhi
🔍 Redis HIT for CARD-2047 → Last seen in Bangalore at 2026-04-05T14:00:00Z
📊 Card CARD-2047 — Bangalore → Delhi | Distance: 1740.2 km | Time: 2 min | Required speed: 52206 km/h
🚨 FRAUD DETECTED for card CARD-2047 | Bangalore → Delhi in 2 min | Risk: EXTREME
📤 Fraud alert published → [Partition 0, Offset 0]
📍 Redis UPDATED: CARD-2047 → Delhi at 2026-04-05T14:02:00Z
✅ Offset 1 committed for partition 1
```

### Notification Service Logs (Terminal 1):

```
╔══════════════════════════════════════════════════════════════════╗
║                    🚨 FRAUD ALERT RECEIVED 🚨                   ║
╠══════════════════════════════════════════════════════════════════╣
║  Alert ID       : f9a8b7c6-...
║  Card ID        : CARD-2047
║  Transaction ID : e5f6g7h8-...
║  ─────────────────────────────────────────────────────────────  ║
║  Previous City  : Bangalore
║  Current City   : Delhi
║  Distance       : 1740.2 km
║  Time Gap       : 2 minutes
║  Required Speed : 52206 km/h
║  ─────────────────────────────────────────────────────────────  ║
║  Risk Level     : EXTREME ⚠️
║  Reason         : Impossible travel detected: Card CARD-2047 was
║                   in Bangalore and then appeared in Delhi (1740.2
║                   km away) within 2 minutes. This requires
║                   superhuman travel speed.
║  Detected At    : 2026-04-05T14:02:01Z
╚══════════════════════════════════════════════════════════════════╝
```

---

## Step 6: Inspect the State

### Check Redis

```bash
docker exec sentinel-redis redis-cli GET "card-location:CARD-2047"
```

**Expected output:**
```json
{
  "cardId": "CARD-2047",
  "lastCity": "Delhi",
  "lastLatitude": 28.6004,
  "lastLongitude": 77.227,
  "lastTransactionTime": "2026-04-05T14:02:00Z"
}
```

### Check Kafka Topics

```bash
# List all topics
docker exec sentinel-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
```

**Expected output:**
```
fraud-alerts
pending-transactions
pending-transactions.DLT
```

### Check Consumer Group Lag

```bash
docker exec sentinel-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group fraud-detection-group \
  --describe
```

**Expected output:**
```
GROUP                  TOPIC                PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
fraud-detection-group  pending-transactions  0          5               5               0
fraud-detection-group  pending-transactions  1          3               3               0
fraud-detection-group  pending-transactions  2          4               4               0
```

LAG = 0 means the consumer is fully caught up! 🎉

---

## Step 7: Test the DLT (Dead Letter Topic)

To test the DLT, temporarily stop Redis while transactions are flowing:

```bash
# Stop Redis
docker stop sentinel-redis

# Send a transaction (this should fail)
**Option 1: Using curl**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-9999",
    "amount": 100.00,
    "merchantName": "Test Store",
    "merchantCity": "Mumbai",
    "latitude": 19.0596,
    "longitude": 72.8295
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw JSON)**:
```json
{
  "cardId": "CARD-9999",
  "amount": 100.00,
  "merchantName": "Test Store",
  "merchantCity": "Mumbai",
  "latitude": 19.0596,
  "longitude": 72.8295
}
```

**Expected Fraud Detector Logs:**
```
📥 Received transaction ... | Card: CARD-9999 | City: Mumbai
❌ Failed to process transaction ...: Unable to connect to Redis
❌ Retry 1/3...
❌ Retry 2/3...
❌ Retry 3/3...
💀 Sending message to DLT — Topic: pending-transactions, Partition: 2, Offset: 5
```

**Restart Redis:**
```bash
docker start sentinel-redis
```

---

## Step 8: Cleanup

```bash
# Stop all services (Ctrl+C in each terminal)

# Stop Docker containers
docker compose down

# Remove volumes (fresh start)
docker compose down -v
```

---

## Bonus: Safe Transaction Test

Send two transactions for the same card in the **same city** — this should NOT trigger fraud:

```bash
# Transaction 1: Card in Mumbai

**Using curl:**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-3891",
    "amount": 800.00,
    "merchantName": "Bandra Linking Road Mall",
    "merchantCity": "Mumbai",
    "latitude": 19.0596,
    "longitude": 72.8295
  }'
```

**Using Postman:**
- **URL**: `http://localhost:8081/api/transactions`
- **Body**: `{"cardId": "CARD-3891", "amount": 800.00, "merchantName": "Bandra Linking Road Mall", "merchantCity": "Mumbai", "latitude": 19.0596, "longitude": 72.8295}`

--- Wait 2 minutes ---

# Transaction 2: Same card, also in Mumbai

**Using curl:**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-3891",
    "amount": 350.00,
    "merchantName": "Juhu Beach Snack Stall",
    "merchantCity": "Mumbai",
    "latitude": 19.0883,
    "longitude": 72.8263
  }'
```

**Using Postman:**
- **URL**: `http://localhost:8081/api/transactions`
- **Body**: `{"cardId": "CARD-3891", "amount": 350.00, "merchantName": "Juhu Beach Snack Stall", "merchantCity": "Mumbai", "latitude": 19.0883, "longitude": 72.8263}`
```

**Expected Fraud Detector Log:**
```
✅ Transaction SAFE for card CARD-3891 — travel speed 52 km/h within limits
```

No fraud alert generated — working as designed! ✅

---

## Architecture Recap

```
You just ran:

  ┌────────────────┐    pending-transactions    ┌─────────────────┐
  │   Transaction   │──────────────────────────▶│  Fraud Detector  │
  │   Producer      │                           │                  │──▶ Redis
  │   (port 8081)   │                           │  (port 8082)     │
  └────────────────┘                           └────────┬─────────┘
                                                        │
                                               fraud-alerts
                                                        │
                                               ┌────────▼─────────┐
                                               │  Notification     │
                                               │  Service           │
                                               │  (port 8083)      │
                                               └──────────────────┘
```

**Congratulations!** You've built and tested a real-time fraud detection pipeline with Kafka and Redis. 🎉

---

> **Back to**: [01_KAFKA_FUNDAMENTALS.md](./01_KAFKA_FUNDAMENTALS.md) | [02_INTEGRATION_GUIDE.md](./02_INTEGRATION_GUIDE.md) | [03_INTERVIEW_PREP.md](./03_INTERVIEW_PREP.md)
