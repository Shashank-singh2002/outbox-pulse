# OutboxPulse — Spring Boot Outbox & Event-Driven Order Service

**OutboxPulse** is a production-style event-driven order service built with **Java 21**, **Spring Boot 3.4**, **Hibernate/JPA**, **Flyway**, **PostgreSQL**, **Apache Kafka**, and **Testcontainers**. It implements the **Transactional Outbox Pattern** to guarantee reliable, atomic event publishing without dual-write inconsistencies.

## Architecture

```mermaid
flowchart LR
    Client["REST Client"] -->|POST /api/v1/orders| API["OrderController"]
    API --> Service["OrderService (@Transactional)"]
    Service -->|Insert| Orders[("PostgreSQL: orders")]
    Service -->|Insert PENDING| Outbox[("PostgreSQL: outbox_events")]
    Relay["OutboxRelayService (SKIP LOCKED)"] -->|Poll & Claim| Outbox
    Relay -->|Publish| Kafka["Kafka: orders.events"]
    Kafka --> Consumer["OrderEventsConsumer"]
    Consumer -->|Deduplicate| Processed[("PostgreSQL: processed_events")]
    Consumer -->|Confirm Order| Orders
    Consumer -->|Poison Pill / Retries Exhausted| DLQ["Kafka: orders.events.dlq"]
```

## Tech Stack

- **Language:** Java 21
- **Framework:** Spring Boot 3.4 (Web, Validation, Data JPA, Actuator, Spring for Apache Kafka)
- **Database & Migrations:** PostgreSQL 16 + Flyway
- **Messaging:** Apache Kafka (`orders.events` + `orders.events.dlq`)
- **Testing:** JUnit 5, MockMvc, `@EmbeddedKafka`, Testcontainers (`PostgreSQLContainer`, `KafkaContainer`)
- **CI/CD:** GitHub Actions

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/v1/health` | Service health check |
| `POST` | `/api/v1/orders` | Create order & atomically enqueue `ORDER_CREATED` outbox event |
| `GET` | `/api/v1/orders/{id}` | Fetch order by UUID |

## Local Build & Tests

Run fast unit & embedded-Kafka tests (no Docker required):

```powershell
.\mvnw.cmd test
```

Run full verification including Testcontainers E2E (`OutboxPulseE2EIT`, requires Docker):

```powershell
.\mvnw.cmd verify
```

## Running & Live Deployment

See [DEPLOYMENT.md](DEPLOYMENT.md) for Docker Compose (`docker compose up --build`), executable JAR execution, and Live Project URL deployment on **Render** (`render.yaml`), **Railway**, **Fly.io**, and **Docker Hub**.

## Roadmap & Engineering Rules

- [PLAN.md](PLAN.md) — 8-stage project roadmap
- [AGENTS.md](AGENTS.md) — Coding conventions, Testcontainers rules, and strict branch/PR workflow
