# PLAN.md — OutboxPulse 8-Stage Roadmap

**Project:** Spring Boot Outbox & Event-Driven Order Service (`OutboxPulse`)  
**Repository:** `https://github.com/Shashank-singh2002/outbox-pulse`  
**Stack:** Java 21, Spring Boot, Hibernate/JPA, PostgreSQL, Apache Kafka, Testcontainers, GitHub Actions  

---

## Stage 1: Understand
**Goal:** Define the problem, reliability guarantees, and system architecture before writing business logic.
- **Problem (Dual-Write Hazard):** Writing to PostgreSQL and publishing to Kafka in the same request without distributed transactions risks partial failure (DB commits while Kafka fails, or Kafka publishes while DB rolls back).
- **Solution (Transactional Outbox Pattern):**
  1. Persist the `Order` and an `OutboxEvent` record atomically in a single PostgreSQL `@Transactional` boundary.
  2. A background **Outbox Relay** polls unpublished events (`FOR UPDATE SKIP LOCKED`), publishes them to Kafka (`orders.events`), and marks them `PUBLISHED` (or retries with exponential backoff).
  3. An **Idempotent Consumer** tracks `event_id` in `processed_events` to guarantee at-least-once delivery never causes duplicate side effects, routing unrecoverable failures to `orders.events.dlq`.

---

## Stage 2: Plan & Base Foundation (`main`)
**Goal:** Establish repository governance, roadmap, and a minimal compiling Spring Boot skeleton that passes a smoke test.
- `AGENTS.md`, `PLAN.md`, `README.md`, `.gitignore`
- Minimal Maven project (`pom.xml`) with Java 21, Spring Web, Spring Data JPA, PostgreSQL driver, Spring Kafka, and Testcontainers dependencies
- `OutboxPulseApplication`, `/api/v1/health` endpoint, and `OutboxPulseApplicationTests` smoke test

---

## Stage 3: Build — Order & Outbox Persistence (`feat/order-outbox-persistence`)
- Domain entities: `Order` (`orders` table) and `OutboxEvent` (`outbox_events` table) with status lifecycle (`PENDING`, `PUBLISHED`, `FAILED`)
- Database schema management (Flyway or JPA/SQL migrations)
- `OrderService` atomic transaction writing both `Order` and `OutboxEvent`
- REST endpoints: `POST /api/v1/orders`, `GET /api/v1/orders/{id}` with validation and problem-detail error responses

---

## Stage 4: Build — Kafka Outbox Relay & Idempotent Consumer (`feat/kafka-outbox-relay` & `feat/idempotent-consumer-dlq`)
- **Branch `feat/kafka-outbox-relay`**:
  - Scheduled Outbox Relay polling `PENDING` events with `SKIP LOCKED`
  - Kafka producer publishing keyed events (`orderId`) to `orders.events`
  - Retry count, `next_attempt_at` backoff, and `FAILED` state handling
- **Branch `feat/idempotent-consumer-dlq`**:
  - Kafka listener consuming `orders.events`
  - `processed_events` deduplication table enforcing idempotency
  - Dead Letter Topic (`orders.events.dlq`) + DLT consumer/logging for poison-pill messages

---

## Stage 5: Test — Testcontainers End-to-End Suite (`test/testcontainers-e2e`)
- Full E2E integration tests spinning up real **PostgreSQL** and **Kafka** via Testcontainers
- Verify atomic order + outbox persistence, relay delivery to Kafka, idempotent duplicate consumption, and DLQ routing on simulated failure

---

## Stage 6: Review (`@codex review` on every PR)
- Every feature branch undergoes PR review (`@codex review`) checking:
  - Transaction boundaries (no Kafka I/O inside DB transactions)
  - Concurrency safety (`SKIP LOCKED`, unique constraints on `processed_events`)
  - Clean Java 21 idioms, error handling, and test coverage

---

## Stage 7: Document (`docs/live-deployment`)
- Architecture & sequence diagrams in `README.md`
- Complete local `docker-compose.yml` (App + PostgreSQL + Kafka + Kafka UI)
- Deployment configs & step-by-step Live Project URL guide (Render / Railway / Fly.io + Docker Hub)

---

## Stage 8: Ship & Automate (`ci/github-actions-release`)
- GitHub Actions CI workflow running build, formatting checks, unit tests, and Testcontainers integration tests on every PR
- Release workflow producing an executable fat JAR + `docker-compose.yml` bundle as a GitHub Release asset
