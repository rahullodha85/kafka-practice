# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Kafka learning project — Spring Boot 3.3 + spring-kafka, Gradle build, Kafka running locally via Docker Compose (KRaft mode, no Zookeeper).

## Prerequisites

- Docker Desktop running
- Java 17+

## Commands

**Linux/macOS:**
```bash
# Build
./gradlew build

# Start Kafka + Kafka UI
docker compose up -d

# Stop Kafka
docker compose down

# Run the Spring Boot app (starts on port 8081)
./gradlew bootRun

# Produce an order — fire-and-forget, key derived from orderId
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-001","product":"Laptop","quantity":2,"totalAmount":2400.00}'

# Produce an order async — response includes partition + offset once broker acks
curl -X POST http://localhost:8081/orders/async \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-001","product":"Monitor","quantity":1,"totalAmount":500.00}'

# Produce a batch of orders in one call
curl -X POST http://localhost:8081/orders/batch \
  -H "Content-Type: application/json" \
  -d '[{"customerId":"cust-001","product":"Mouse","quantity":2,"totalAmount":50.00},{"customerId":"cust-002","product":"Keyboard","quantity":1,"totalAmount":80.00}]'
```

**Windows (PowerShell):**
```powershell
# Build
gradlew.bat build

# Start Kafka + Kafka UI
docker compose up -d

# Stop Kafka
docker compose down

# Run the Spring Boot app (starts on port 8081)
gradlew.bat bootRun

# Produce an order — fire-and-forget, key derived from orderId
curl.exe -X POST http://localhost:8081/orders `
  -H "Content-Type: application/json" `
  -d '{\"customerId\":\"cust-001\",\"product\":\"Laptop\",\"quantity\":2,\"totalAmount\":2400.00}'

# Produce an order async — response includes partition + offset once broker acks
curl.exe -X POST http://localhost:8081/orders/async `
  -H "Content-Type: application/json" `
  -d '{\"customerId\":\"cust-001\",\"product\":\"Monitor\",\"quantity\":1,\"totalAmount\":500.00}'

# Produce a batch of orders in one call
curl.exe -X POST http://localhost:8081/orders/batch `
  -H "Content-Type: application/json" `
  -d '[{\"customerId\":\"cust-001\",\"product\":\"Mouse\",\"quantity\":2,\"totalAmount\":50.00},{\"customerId\":\"cust-002\",\"product\":\"Keyboard\",\"quantity\":1,\"totalAmount\":80.00}]'
```

Kafka UI is available at http://localhost:8080 — use it to inspect topics, partitions, messages, and consumer group lag.

## Architecture

Single Gradle module. Spring Boot auto-configuration wires Kafka; no manual broker wiring needed.

```
src/main/java/com/example/kafka/
├── KafkaPracticeApplication.java          # @SpringBootApplication entry point
├── config/
│   └── KafkaTopicConfig.java              # Declares 'orders' topic bean (3 partitions)
├── model/
│   └── Order.java                         # JSON-serializable order event
├── producer/
│   ├── OrderController.java               # POST /orders, /orders/async, /orders/batch
│   └── OrderProducerService.java          # Extends KafkaTemplateProducerService<Order> from kafka-producer-lib
└── consumer/
    ├── InventoryConsumerService.java      # @KafkaListener group: inventory-service
    └── NotificationConsumerService.java  # @KafkaListener group: notification-service

src/main/resources/
└── application.yml                        # Kafka bootstrap, serializers, server port
```

**Topic:** `orders` — 3 partitions, replication factor 1.  
**Key:** `orderId` — ensures all messages for the same order go to the same partition.  
**Two consumer groups** subscribe independently; each receives every message.

## Kafka concepts demonstrated

| Concept | Where |
|---|---|
| KRaft mode (no Zookeeper) | `docker-compose.yml` |
| Topic creation via bean | `KafkaTopicConfig` — `TopicBuilder` |
| `KafkaTemplate` — typed send with key | `OrderProducerService` |
| `CompletableFuture<SendResult>` — async ack with partition + offset | `OrderProducerService.sendAsync` / `POST /orders/async` |
| Generic producer interface | `KafkaProducerService<T>` — decouples controller from `KafkaTemplate` |
| Batch send | `OrderProducerService.sendBatch` / `POST /orders/batch` |
| `JsonSerializer` / `JsonDeserializer` | `application.yml` |
| `@KafkaListener` — consumer groups | `InventoryConsumerService`, `NotificationConsumerService` |
| `auto.offset.reset=earliest` | `application.yml` |
| Spring Boot auto-configuration | No manual `KafkaProducer` / `KafkaConsumer` setup needed |

## kafka-producer-lib

A reusable Kafka producer library extracted from this project, located at `../kafka-producer-lib`.

**Library contents (`com.example.kafka.lib.producer`):**
- `KafkaProducerService<T>` — generic producer interface
- `KafkaTemplateProducerService<T>` — abstract class; subclasses implement `keyFor()` and optionally `ensureId()`
- `ProducerErrorHandler` — `@FunctionalInterface` for error handling
- `LoggingProducerErrorHandler` — default impl (logs failures)

**Current setup — Gradle composite build (local development):**

`settings.gradle` in this project includes the library as a local build:
```gradle
includeBuild '../kafka-producer-lib'
```
`build.gradle` references it by Maven coordinate (Gradle substitutes the local project):
```gradle
implementation 'com.example:kafka-producer-lib:0.1.0'
```
IntelliJ: **File → Reload All Gradle Projects** to get full source navigation.

**Publishing to Nexus:**

Add to `kafka-producer-lib/build.gradle`:
```gradle
plugins {
    id 'maven-publish'
}

publishing {
    publications {
        mavenJava(MavenPublication) {
            from components.java
        }
    }
    repositories {
        maven {
            url = version.endsWith('SNAPSHOT')
                    ? 'https://your-nexus-host/repository/maven-snapshots/'
                    : 'https://your-nexus-host/repository/maven-releases/'
            credentials {
                username = project.findProperty('nexusUser') ?: System.getenv('NEXUS_USER')
                password = project.findProperty('nexusPassword') ?: System.getenv('NEXUS_PASSWORD')
            }
        }
    }
}
```
Publish: `.\gradlew.bat publish` (run inside `kafka-producer-lib`).

**Referencing the published JAR (after publishing to Nexus):**

Remove `includeBuild` from `settings.gradle`, then add the Nexus repo to `build.gradle`:
```gradle
repositories {
    mavenCentral()
    maven {
        url 'https://your-nexus-host/repository/maven-releases/'
        credentials {
            username = project.findProperty('nexusUser') ?: System.getenv('NEXUS_USER')
            password = project.findProperty('nexusPassword') ?: System.getenv('NEXUS_PASSWORD')
        }
    }
}
```
The dependency coordinate stays the same: `implementation 'com.example:kafka-producer-lib:0.1.0'`

## Docker Compose notes

Two listeners are configured on the Kafka broker:
- `PLAINTEXT://localhost:9092` — used by the Spring Boot app running on the host
- `INTERNAL://kafka:29092` — used by Kafka UI running inside Docker
