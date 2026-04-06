# Troubleshooting Guide for Real-Time Fraud Detection System

## Issue: `mvn spring-boot:run` does not work

### Problem
When running `mvn spring-boot:run` from the command line, you get an error like:
```
[ERROR] Failed to execute goal org.springframework.boot:spring-boot-maven-plugin:3.3.5:run (default-cli) on project sentinel-fraud-detection: Unable to find a suitable main class, please add a 'mainClass' property
```

### Root Cause
- Maven is not installed globally on the system.
- Running `mvn spring-boot:run` on the root `pom.xml` (multi-module parent) fails because it has no main class.
- Each service (fraud-detector, notification-service, transaction-producer) has its own main class in their respective `Application.java` files, e.g., `FraudDetectorApplication.java`.

### Solution: Use Maven Wrapper
Maven Wrapper allows running Maven without global installation. It downloads Maven locally.

#### Step 1: Set Up Maven Wrapper in Project Root
- Create `.mvn/wrapper/` directory.
- Download `maven-wrapper.jar` and `maven-wrapper.properties` to `.mvn/wrapper/`.
- Create `mvnw.cmd` (for Windows) in the root.

#### Step 2: Copy Wrapper to Each Service Module
To run services individually, copy the wrapper files to each module:
- `fraud-detector/.mvn/wrapper/`
- `notification-service/.mvn/wrapper/`
- `transaction-producer/.mvn/wrapper/`
- And `mvnw.cmd` in each module directory.

Use these PowerShell commands from the project root:

For Fraud Detector:
```
cd fraud-detector
Copy-Item "..\.mvn\wrapper\maven-wrapper.jar" ".mvn\wrapper\maven-wrapper.jar"
Copy-Item "..\.mvn\wrapper\maven-wrapper.properties" ".mvn\wrapper\maven-wrapper.properties"
Copy-Item "..\mvnw.cmd" "mvnw.cmd"
```

For Notification Service:
```
cd notification-service
Copy-Item "..\.mvn\wrapper\maven-wrapper.jar" ".mvn\wrapper\maven-wrapper.jar"
Copy-Item "..\.mvn\wrapper\maven-wrapper.properties" ".mvn\wrapper\maven-wrapper.properties"
Copy-Item "..\mvnw.cmd" "mvnw.cmd"
```

For Transaction Producer:
```
cd transaction-producer
Copy-Item "..\.mvn\wrapper\maven-wrapper.jar" ".mvn\wrapper\maven-wrapper.jar"
Copy-Item "..\.mvn\wrapper\maven-wrapper.properties" ".mvn\wrapper\maven-wrapper.properties"
Copy-Item "..\mvnw.cmd" "mvnw.cmd"
```

#### Step 3: Run Services
From each service directory:
- Fraud Detector: `cd fraud-detector; .\mvnw.cmd spring-boot:run`
- Notification Service: `cd notification-service; .\mvnw.cmd spring-boot:run`
- Transaction Producer: `cd transaction-producer; .\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--sentinel.scheduler.enabled=false"`

#### Alternative: Run from Root with Module Specification
From project root:
- `.\mvnw.cmd -pl fraud-detector -am spring-boot:run`
- `.\mvnw.cmd -pl notification-service -am spring-boot:run`
- `.\mvnw.cmd -pl transaction-producer -am spring-boot:run "-Dspring-boot.run.arguments=--sentinel.scheduler.enabled=false"`

### Prerequisites
- Java 17 installed (check with `java -version`).
- Docker Compose running for Kafka and Redis (run `docker-compose up` in root).

### Main Classes
Each service has a main class:
- Fraud Detector: `com.sentinel.detector.FraudDetectorApplication`
- Notification Service: (similar structure)
- Transaction Producer: (similar structure)

If issues persist, check for dependency downloads or configuration errors in `application.yml`.
