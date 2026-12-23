# AGENTS.md — OutboxPulse Engineering & Workflow Rules

This file defines the mandatory conventions, architecture rules, and Git workflow for **OutboxPulse** (`outbox-pulse`).

---

## 1. Tech Stack & Language Conventions
- **Java 21**: Use modern Java 21 features where they improve clarity (records for DTOs/events, pattern matching, text blocks, `switch` expressions).
- **Spring Boot 3.4.x**: Prefer constructor injection (no field `@Autowired`). Keep controllers thin; place business logic and transaction boundaries in `@Service` classes.
- **Hibernate / JPA**:
  - Always define explicit table/column names (`@Table`, `@Column`).
  - Keep `@Transactional` boundaries crisp. Never hold a DB transaction open across network/Kafka calls.
- **PostgreSQL & Kafka**:
  - Order creation and outbox event insertion MUST occur in the **same** local PostgreSQL transaction (Transactional Outbox Pattern).
  - Outbox relay polling MUST use row-level locking (`FOR UPDATE SKIP LOCKED`) to support safe concurrent instances.
  - Kafka consumers MUST be idempotent (deduplicate using a `processed_events` table) and route poison pills to a Dead Letter Topic (DLQ).

---

## 2. Code Formatting & Quality Checks
- **Spotless / Checkstyle**: Keep formatting consistent (4-space indentation for Java, 2-space for YAML/XML, no unused imports, max line length 120).
- Every public class and non-trivial service method should have concise Javadoc explaining *why* and any transaction/concurrency invariants.
- No secrets, credentials, or local machine paths may ever be committed.

---

## 3. Testing & Testcontainers Rules
- **Unit Tests (`*Test.java`)**: Fast, isolated, no Docker or external services required.
- **Integration / E2E Tests (`*IT.java` or `@Tag("integration")`)**:
  - Use **Testcontainers** (`PostgreSQLContainer`, `KafkaContainer`) with Spring Boot `@ServiceConnection`.
  - Never rely on a pre-installed local Postgres or Kafka instance for automated tests.
- **Smoke Test**: `OutboxPulseApplicationTests` must always pass cleanly on `main`.

---

## 4. Strict Git & Branching Workflow (MANDATORY)
1. **`main` is the clean integration branch.** Never commit new features directly to `main` after the base foundation is pushed.
2. **One Feature / Stage = One Branch + One PR**:
   Every new feature, test suite, CI workflow, or documentation update MUST be developed on a dedicated branch created from the latest `main`:
   - `feat/order-outbox-persistence`
   - `feat/kafka-outbox-relay`
   - `feat/idempotent-consumer-dlq`
   - `test/testcontainers-e2e`
   - `ci/github-actions-release`
   - `docs/live-deployment`
3. **Pull Request & Review Gate**:
   - Push the feature branch to `origin`.
   - Open a Pull Request targeting `main` on GitHub.
   - Run `@codex review` on the PR and resolve all review comments before merging.
   - Merge into `main`, pull `main` locally, and only then branch off for the next stage.
