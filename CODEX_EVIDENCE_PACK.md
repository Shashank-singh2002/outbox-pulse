# Codex Evidence Pack — OutboxPulse

**Project:** Spring Boot Outbox & Event-Driven Order Service (`OutboxPulse`)  
**Repository:** `https://github.com/Shashank-singh2002/outbox-pulse`  
**Branch Verified:** `main` (`088750b`)  
**Date:** 2026-12-28  

---

## 1. Environment & Verified Execution Results

| Check | Command | Observed Result |
| :--- | :--- | :--- |
| **OS / Shell** | `[System.Environment]::OSVersion.VersionString` | `Microsoft Windows NT 10.0.26300.0` (Windows 11 amd64) / PowerShell |
| **Git** | `git --version` | `git version 2.47.1.windows.1` |
| **Java** | `java -version` | `java version "21.0.8" 2025-07-15 LTS` (`21.0.8+12-LTS-250`) |
| **Maven Wrapper** | `.\mvnw.cmd --version` | `Apache Maven 3.10.2` |
| **Unit & Embedded Kafka Tests** | `.\mvnw.cmd test -B` | **BUILD SUCCESS** — `Tests run: 9, Failures: 0, Errors: 0, Skipped: 0` (`02:06 min`) |
| **Executable JAR Packaging** | `.\mvnw.cmd package -DskipTests -B` | **BUILD SUCCESS** — `target/outbox-pulse-0.1.0-SNAPSHOT.jar` (`76,191,254` bytes, `17.404 s`) |
| **Testcontainers E2E (`*IT`)** | `.\mvnw.cmd verify` | Compiled cleanly (`OutboxPulseE2EIT.java`); local Docker daemon not running for Testcontainers (`Could not find a valid Docker environment`). Configured to run in GitHub Actions Ubuntu CI (`.github/workflows/ci.yml`). |

---

## 2. Evidence Mapped to Judging Rubric

### A. Lifecycle Coverage and Depth (30%)
All 8 planned stages in `PLAN.md` were executed end-to-end across dedicated branches and merged into `main` via Pull Requests `#1`–`#6`:

1. **Stage 1 (Understand)** & **Stage 2 (Plan & Base Foundation)** — `4767b92` on `main`: `AGENTS.md`, `PLAN.md`, `README.md`, `.gitignore`, Spring Boot 3.4.1 + Java 21 skeleton, `/api/v1/health`, and `OutboxPulseApplicationTests`.
2. **Stage 3 (Build — Order & Outbox Persistence)** — PR `#1` (`feat/order-outbox-persistence` → `01fd651`): Flyway `V1__init_orders_and_outbox.sql`, `OrderEntity`, `OutboxEventEntity`, `OrderService`, `OrderController`, `GlobalExceptionHandler`, `OrderOutboxIntegrationTest`.
3. **Stage 4a (Build — Kafka Outbox Relay)** — PR `#2` (`feat/kafka-outbox-relay` → `49276de`): `OutboxProperties`, `OutboxConfig`, `OutboxClaimService`, `OutboxRelayService`, `OutboxRelayScheduler`, `OutboxRelayIntegrationTest`, `OutboxRelayRetryTest`.
4. **Stage 4b (Build — Idempotent Consumer & DLQ)** — PR `#3` (`feat/idempotent-consumer-dlq` → `8c3f143`): Flyway `V2__init_processed_events.sql`, `ProcessedEventEntity`, `KafkaConsumerConfig`, `OrderEventProcessor`, `OrderEventsConsumer`, `OrderDlqConsumer`, `IdempotentConsumerIntegrationTest`.
5. **Stage 5 (Test — Testcontainers E2E)** — PR `#4` (`test/testcontainers-e2e` → `d16f34c`): `maven-failsafe-plugin` in `pom.xml`, `OutboxPulseE2EIT` (`postgres:16-alpine` + `confluentinc/cp-kafka:7.6.1`).
6. **Stage 6 (Review)** — PR-based merge workflow (`#1`–`#6`) enforcing clean separation of concerns per branch.
7. **Stage 7 (Document & Ship Config)** — PR `#5` (`docs/live-deployment` → `fdc1a8a`): `Dockerfile`, `docker-compose.yml`, `render.yaml`, `DEPLOYMENT.md`, updated `README.md`.
8. **Stage 8 (Automate — CI & Release)** — PR `#6` (`ci/github-actions-release` → `088750b`): `.github/workflows/ci.yml` and `.github/workflows/release.yml`.

### B. Codex Capability Use and Fit (25%)
- `AGENTS.md` defines coding conventions (Java 21 records, constructor injection, explicit `@Transactional` boundaries, Testcontainers rules) and a strict one-feature-per-branch + PR + `@codex review` workflow.
- Every stage was planned in `PLAN.md`, implemented on an isolated branch, verified with Maven tests before committing, and merged via GitHub PRs `#1`–`#6`.

### C. Model and Reasoning-Effort Discipline (20%)
- **Right-sized increments:** Minimal compiling skeleton on `main` first, followed by single-concern feature branches.
- **Fast vs. heavy test split:** Fast unit and `@EmbeddedKafka` tests (`*Test.java`) run in `.\mvnw.cmd test` without Docker; Docker-backed Testcontainers E2E (`OutboxPulseE2EIT.java`) is separated into `maven-failsafe-plugin` (`verify` phase) so local iteration stays fast.

### D. Working Result and Engineering Craft (15%)
- **Atomic Persistence (`OrderService`):** Persists `OrderEntity` and `OutboxEventEntity` (`ORDER_CREATED`, `PENDING`) in a single PostgreSQL `@Transactional` boundary; verified by rollback test in `OrderOutboxIntegrationTest`.
- **Lock-Safe Outbox Relay (`OutboxClaimService` + `OutboxRelayService`):** Claims due rows with `FOR UPDATE SKIP LOCKED` and a short lease (`claimUntil`) in a brief DB transaction, releases the DB connection before Kafka I/O, and marks `PUBLISHED` or applies exponential backoff (`recordFailure` → `FAILED` after `maxRetries`).
- **Idempotent Consumer & DLQ (`OrderEventProcessor` + `KafkaConsumerConfig`):** Deduplicates via `processed_events` (`event_id` PK), transitions orders `CREATED` → `CONFIRMED`, and routes poison-pill messages via `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` to `orders.events.dlq`.
- **API & Validation:** `POST /api/v1/orders`, `GET /api/v1/orders/{id}`, `GET /api/v1/health`, and RFC 7807 `ProblemDetail` error responses (`GlobalExceptionHandler`).

### E. Problem Worth Solving and Originality (10%)
- Solves the classic **distributed dual-write problem** between PostgreSQL and Apache Kafka without 2PC/XA, guaranteeing at-least-once event publishing and effectively-once downstream order confirmation.

---

## 3. Limitations & Next Steps
- **Local Docker/Testcontainers:** `OutboxPulseE2EIT` compiled cleanly but could not run locally because no Docker daemon was running on the local machine; it is wired to run automatically on Ubuntu runners in `.github/workflows/ci.yml`.
- **Ship Actions:** Push tag `v0.1.0` (or run the `Release` workflow) for the GitHub Release JAR + Compose bundle, and deploy `render.yaml` for the Live Project URL.
