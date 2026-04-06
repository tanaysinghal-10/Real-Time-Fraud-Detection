# 🧪 Complete Sample Test Cases Guide

This document provides a set of complete, step-by-step test cases you can run to understand exactly how the Sentinel Fraud Detection System handles different real-world scenarios. 

We will run these one by one so you can clearly see the inputs and the system's corresponding reactions.

---

## 🌐 Swagger / OpenAPI and Postman Support

We have added Swagger/OpenAPI support to the project to make testing easier! Once the services are running, you can test these APIs without the terminal:

1. **View the Swagger UI:** Open your browser and go to `http://localhost:8081/swagger-ui/index.html`. This provides a beautiful web interface to see and test all available endpoints dynamically.
2. **Import into Postman (Automatic):** You can auto-generate all Postman collections by importing this URL directly into Postman: `http://localhost:8081/v3/api-docs`.

Below, we have also provided manual blocks for both **curl** and **Postman** for every test case step so you can simply copy and paste!

---

## 🛠️ Preliminary Setup: Start the System Manually

Before running these test cases, we need the system running in "manual" mode. We will disable the automatic transaction generator so we can control exactly what happens.

### Step 1: Start the Database & Messaging System (Docker)
Open a terminal at the root of the project and run:
```bash
docker compose up -d
```
*Wait about 30 seconds for Kafka and Redis to fully start.*

### Step 2: Start the Microservices
Open three new terminal windows (one for each service) and run these commands from the project root:

**Terminal 1 (Notification Service):**
```bash
cd notification-service
.\mvnw.cmd spring-boot:run
```

**Terminal 2 (Fraud Detector):**
```bash
cd fraud-detector
.\mvnw.cmd spring-boot:run
```

**Terminal 3 (Transaction Producer - Manual Mode):**
*(Note the extra command here to turn off the automatic scheduler)*
```bash
cd transaction-producer
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--sentinel.scheduler.enabled=false"
```

Once all three terminal windows show `Started ... Application`, you are ready! Open a **4th terminal** or open **Postman** to run the test cases below.

---

## 🧪 Test Case 1: The "Impossible Travel" Fraud

**Objective:** Verify the system flags a transaction as fraudulent if the same card is used in two geographically distant locations within a time span that makes travel physically impossible.

### Step A: Make a valid purchase in Bangalore

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-TEST-1",
    "amount": 250.00,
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
- **Body (raw)**:
```json
{
  "cardId": "CARD-TEST-1",
  "amount": 250.00,
  "merchantName": "Starbucks Koramangala",
  "merchantCity": "Bangalore",
  "latitude": 12.9352,
  "longitude": 77.6245
}
```

**What to look for:**
- **Terminal 2 (Fraud Detector):** You will see logs stating `Redis MISS for CARD-TEST-1`. The system notes that this is the first time seeing this card and saves the location (Bangalore) into the Redis memory.

### Step B: Make a purchase in Delhi (2 minutes later)

*Wait a few seconds, then execute this command:*

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-TEST-1",
    "amount": 12000.00,
    "merchantName": "Khan Market Jewelry",
    "merchantCity": "Delhi",
    "latitude": 28.6004,
    "longitude": 77.2270
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw)**:
```json
{
  "cardId": "CARD-TEST-1",
  "amount": 12000.00,
  "merchantName": "Khan Market Jewelry",
  "merchantCity": "Delhi",
  "latitude": 28.6004,
  "longitude": 77.2270
}
```

**What to look for:**
- **Terminal 2 (Fraud Detector):** The system sees the card was just in Bangalore. It calculates the distance (~1700km) and timespan, realizing the person would have to travel at 50,000+ km/h. It logs: `🚨 FRAUD DETECTED` and publishes an alert.
- **Terminal 1 (Notification Service):** You will see a giant `🚨 FRAUD ALERT RECEIVED 🚨` banner detailing the Impossible Travel.

---

## 🧪 Test Case 2: The Safe, Normal Transaction

**Objective:** Verify the system allows rapid transactions if they occur in the same geographical area (representing logical, realistic movement like moving between stores in a mall).

### Step A: Make a valid purchase in Mumbai

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-SAFE-99",
    "amount": 800.00,
    "merchantName": "Bandra Mall",
    "merchantCity": "Mumbai",
    "latitude": 19.0596,
    "longitude": 72.8295
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw)**:
```json
{
  "cardId": "CARD-SAFE-99",
  "amount": 800.00,
  "merchantName": "Bandra Mall",
  "merchantCity": "Mumbai",
  "latitude": 19.0596,
  "longitude": 72.8295
}
```

### Step B: Make another purchase nearby in Mumbai

*Wait a few seconds and run this:*

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-SAFE-99",
    "amount": 350.00,
    "merchantName": "Juhu Coffee Shop",
    "merchantCity": "Mumbai",
    "latitude": 19.0883,
    "longitude": 72.8263
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw)**:
```json
{
  "cardId": "CARD-SAFE-99",
  "amount": 350.00,
  "merchantName": "Juhu Coffee Shop",
  "merchantCity": "Mumbai",
  "latitude": 19.0883,
  "longitude": 72.8263
}
```

**What to look for:**
- **Terminal 2 (Fraud Detector):** You will see a log saying `✅ Transaction SAFE`. The distance is small, and the travel speed required is normal (e.g., ~50 km/h in a car).
- **Terminal 1 (Notification Service):** Nothing happens! No alert is sounded because the system successfully determined this was a normal user pattern.

---

## 🧪 Test Case 3: The System Outage (Dead Letter Topic)

**Objective:** See what happens when a critical part of our system (Redis) crashes. Messages shouldn't be lost; they should be automatically retried and eventually sent to a "Dead Letter Topic" (DLT) for manual review.

### Step A: Simulate a Database Crash
In your terminal, intentionally stop the Redis database:
```bash
docker stop sentinel-redis
```

### Step B: Try to send a transaction

**Option 1: Using curl (Terminal)**
```bash
curl -X POST http://localhost:8081/api/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "cardId": "CARD-FAIL-00",
    "amount": 100.00,
    "merchantName": "Test Store",
    "merchantCity": "Pune",
    "latitude": 18.5204,
    "longitude": 73.8567
  }'
```

**Option 2: Using Postman**
- **Method**: `POST`
- **URL**: `http://localhost:8081/api/transactions`
- **Headers**: `Content-Type: application/json`
- **Body (raw)**:
```json
{
  "cardId": "CARD-FAIL-00",
  "amount": 100.00,
  "merchantName": "Test Store",
  "merchantCity": "Pune",
  "latitude": 18.5204,
  "longitude": 73.8567
}
```

**What to look for:**
- **Terminal 3 (Producer):** It successfully accepts the API call and puts it in Kafka.
- **Terminal 2 (Fraud Detector):** It tries to process the transaction but realizes Redis is down. You will see it log: `❌ Retry 1/3...`, wait, then try again up to 3 times. When it finally gives up, it logs: `💀 Sending message to DLT`. The message is safely set aside in a special Kafka topic so it isn't lost forever.

### Step C: Fix the System
Turn the Redis database back on:
```bash
docker start sentinel-redis
```
*Any future transactions will now resume processing normally!*

---

🎉 **Congratulations!** By running these three specific test cases, you've experienced the core logic (Rule Engine), the happy path (Safe Transaction), and the fault-tolerance (System Outage) of the Sentinel system.
