# OutboxPulse — Spring Boot Outbox & Event-Driven Order Service

**OutboxPulse** is a production-style event-driven order service built with **Java 21**, **Spring Boot**, **Hibernate/JPA**, **PostgreSQL**, **Apache Kafka**, and **Testcontainers**. It implements the **Transactional Outbox Pattern** to guarantee reliable, atomic event publishing without dual-write inconsistencies.

## Architecture Overview

1. **Atomic Persistence:** Incoming order requests persist both the `Order` and an `OutboxEvent` in the same PostgreSQL transaction.
2. **Outbox Relay:** A background worker safely polls unpublished outbox rows (`FOR UPDATE SKIP LOCKED`) and publishes them to Kafka.
3. **Idempotent Consumer & DLQ:** Downstream consumers deduplicate events via a `processed_events` table and route unrecoverable messages to a Dead Letter Topic (DLQ).

## Tech Stack

- **Language:** Java 21
- **Framework:** Spring Boot 3.4 (Web, Data JPA, Actuator, Spring for Apache Kafka)
- **Database:** PostgreSQL
- **Messaging:** Apache Kafka
- **Testing:** JUnit 5, Spring Boot Test, Testcontainers (PostgreSQL & Kafka)
- **CI/CD:** GitHub Actions

## Project Status

Currently at **Stage 2 (Base Foundation on `main`)**:
- [x] `AGENTS.md` — Engineering & strict branch/PR workflow rules
- [x] `PLAN.md` — 8-stage project roadmap
- [x] Minimal compiling Spring Boot skeleton + smoke test

## Local Build & Smoke Test

```bash
./mvnw test
```

On Windows PowerShell:

```powershell
.\mvnw.cmd test
```

## Git Workflow

All features are developed on separate branches off `main` (see [AGENTS.md](AGENTS.md) and [PLAN.md](PLAN.md)) and reviewed via Pull Request before merging.
