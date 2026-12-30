# OutboxPulse — Spring Boot Outbox & Event-Driven Order Service

**OutboxPulse** is a production-style event-driven order service built with **Java 21**, **Spring Boot 3.4**, **Hibernate/JPA**, **Flyway**, **PostgreSQL**, **Apache Kafka**, and **Testcontainers**. It implements the **Transactional Outbox Pattern** to guarantee reliable, atomic event publishing without dual-write inconsistencies, complete with an interactive live Control Plane UI.

## Architecture

```mermaid
flowchart LR
    Client["REST Client / Control Plane UI"] -->|POST /api/v1/orders| API["OrderController (+ Idempotency-Key)"]
    API --> Service["OrderService (@Transactional)"]
    Service -->|Insert| Orders[("PostgreSQL: orders")]
    Service -->|Insert PENDING| Outbox[("PostgreSQL: outbox_events")]
    Relay["OutboxRelayService (SKIP LOCKED)"] -->|Poll & Claim| Outbox
    Relay -->|Publish| Kafka["Kafka: orders.events"]
    Kafka --> Consumer["OrderEventsConsumer"]
    Consumer -->|Deduplicate| Processed[("PostgreSQL: processed_events")]
    Consumer -->|Confirm Order| Orders
    Consumer -->|Poison Pill / Retries Exhausted| DLQ["Kafka: orders.events.dlq"]
    DLQ --> DLQStore[("PostgreSQL: dead_letter_events")]
```

## Key Features

- **Atomic Outbox Persistence:** `orders`, `outbox_events`, and `http_idempotency_keys` written in one PostgreSQL `@Transactional` boundary (`V1`–`V4` Flyway migrations).
- **Concurrency-Safe Kafka Relay:** `FOR UPDATE SKIP LOCKED` claim-then-publish with short DB leases, exponential backoff, and `FAILED` state handling.
- **Idempotent Consumer & Persistent DLQ Workbench:** Deduplication via `processed_events`, dead-letter quarantine in `dead_letter_events`, and 1-click requeue (`POST /api/v1/dlq/{id}/requeue`).
- **Interactive Control Plane UI (`/`):** Live 4-stage pipeline visualizer, 1-click happy-path & chaos/DLQ simulators, HTTP `Idempotency-Key` tester, order audit timeline viewer, and real-time SSE activity feed.
- **Observability & Tracing:** `X-Correlation-Id` MDC propagation, custom Micrometer gauges (`/actuator/metrics`), OpenAPI / Swagger UI (`/swagger-ui.html`), and audit JSON export (`/api/v1/outbox/export`).

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/api/v1/health` | Service health check |
| `GET` | `/api/v1/system/architecture` | Runtime topology & reliability guarantees |
| `POST` | `/api/v1/orders` | Create order (supports `Idempotency-Key` header) |
| `GET` | `/api/v1/orders` | List recent orders |
| `GET` | `/api/v1/orders/{id}` | Fetch order by UUID |
| `GET` | `/api/v1/orders/{id}/timeline` | Unified audit trail (`orders` + `outbox_events` + `processed_events`) |
| `POST` | `/api/v1/orders/{id}/cancel` | Cancel order & enqueue `ORDER_CANCELLED` event |
| `GET` | `/api/v1/outbox` | List outbox events (optional `?status=` filter) |
| `GET` | `/api/v1/outbox/stats` | Aggregated counts, DLQ count & average relay latency |
| `POST` | `/api/v1/outbox/{id}/retry` | Replay a `FAILED` outbox event |
| `POST` | `/api/v1/outbox/pulse` | Trigger an on-demand outbox relay cycle |
| `GET` | `/api/v1/outbox/stream` | Real-time Server-Sent Events (SSE) activity stream |
| `GET` | `/api/v1/outbox/export` | Download outbox audit log as JSON |
| `POST` | `/api/v1/outbox/simulate/happy-path` | Run end-to-end Transactional Outbox demo |
| `POST` | `/api/v1/outbox/simulate/failure` | Simulate broker failure & retry exhaustion |
| `POST` | `/api/v1/outbox/simulate/dlq` | Simulate poison-pill message routed to DLQ |
| `GET` | `/api/v1/dlq` | List quarantined & requeued DLQ messages |
| `POST` | `/api/v1/dlq/{id}/requeue` | Requeue a quarantined DLQ message to `PENDING` |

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
