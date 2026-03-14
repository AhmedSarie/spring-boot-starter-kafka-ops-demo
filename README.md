# Spring Boot Starter Kafka Ops — Demo

A demo application showing how to use [spring-boot-starter-kafka-ops](https://github.com/AhmedSarie/spring-boot-starter-kafka-ops) with both **Avro** and **Protobuf** consumers.

## What's inside

| Consumer | Format | Topic | DLT | Retry |
|----------|--------|-------|-----|-------|
| `OrderConsumer` | Avro | `orders` | `orders.DLT` | `orders-retry` |
| `PaymentConsumer` | Protobuf | `payments` | `payments.DLT` | `payments-retry` |

On startup, the app seeds 12 messages per topic + 3 messages per DLT, so the console has data to browse immediately.

## Prerequisites

- Java 17+
- Docker

## Run

```bash
# 1. Start Kafka and Schema Registry
docker-compose up -d

# 2. Wait ~20 seconds for Kafka to be ready, then start the app
./mvnw spring-boot:run

# 3. Open the console
open http://localhost:8080/kafka-ops/index.html
```

## What to try

- **Browse topics** — click a topic in the sidebar, browse messages by offset or timestamp
- **Poll a message** — pick an offset, see the full payload with key, headers, and metadata
- **Inspect the DLT** — click `orders.DLT` or `payments.DLT` to see failed messages
- **Drain the DLT** — click "Start" on DLT routing to move messages from DLT to retry
- **Correct a message** — edit a message payload and send it back through the consumer

## Cleanup

```bash
docker-compose down -v
```

## Links

- [Library](https://github.com/AhmedSarie/spring-boot-starter-kafka-ops)
- [Documentation](https://ahmedsarie.github.io/spring-boot-starter-kafka-ops)
