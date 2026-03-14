# Spring Boot Starter Kafka Ops — Demo

A demo application showing how to use [spring-boot-starter-kafka-ops](https://github.com/AhmedSarie/spring-boot-starter-kafka-ops) with multiple serialization formats. The app seeds sample data on startup so the console has messages to browse immediately.

## Consumers

| Consumer            | Key    | Value    | Topic       | DLT / Retry |
|---------------------|--------|----------|-------------|-------------|
| `OrderConsumer`     | Avro   | Avro     | `orders`    | Yes         |
| `PaymentConsumer`   | String | Protobuf | `payments`  | Yes         |
| `ShipmentConsumer`  | JSON   | JSON     | `shipments` | Yes         |
| `InventoryConsumer` | String | Avro     | `inventory` | No          |

## Quick start

```bash
# Start Kafka and Schema Registry
docker-compose up -d

# Wait ~20s for Kafka, then start the app
./mvnw spring-boot:run
```

Open the console at [http://localhost:8080/kafka-ops/index.html](http://localhost:8080/kafka-ops/index.html)

## Browse and search

Select a topic, browse messages by offset or timestamp, and filter results. This example uses the **inventory** topic (String key + Avro value).

![Browse and search](docs/assets/browse-and-search.gif)

## Inspect and correct

Expand a DLT message to see its key, headers (with error metadata), and payload. Edit the value and send a correction with a visual diff. This example uses the **shipments** DLT (JSON key + JSON value).

![Inspect and correct](docs/assets/inspect-and-correct.gif)

## DLT drain

Drain messages from a Dead Letter Topic back to the retry topic for reprocessing. This example uses the **payments** consumer (String key + Protobuf value).

![DLT drain](docs/assets/dlt-drain.gif)

## Cleanup

```bash
docker-compose down -v
```

## Links

- [Library](https://github.com/AhmedSarie/spring-boot-starter-kafka-ops)
- [Documentation](https://ahmedsarie.github.io/spring-boot-starter-kafka-ops)
