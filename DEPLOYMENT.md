# Deployment Guide — OutboxPulse

This guide covers running **OutboxPulse** locally with Docker Compose, running the GitHub Release executable JAR, and deploying a Live Project URL on **Render**, **Railway**, or **Fly.io**.

---

## 1. Local Full Stack (Docker Compose)

Start PostgreSQL 16, Apache Kafka (KRaft mode), and OutboxPulse:

```bash
docker compose up --build
```

Verify health:

```bash
curl http://localhost:8080/api/v1/health
```

Create an order and observe its status transition (`CREATED` → `CONFIRMED` via the outbox relay & idempotent consumer):

```bash
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "cust-101",
    "productSku": "SKU-LAPTOP-01",
    "quantity": 1,
    "totalAmount": 1299.99,
    "currency": "USD"
  }'
```

---

## 2. Running the GitHub Release Executable JAR

Download `outbox-pulse-<version>.jar` and `docker-compose.yml` from the GitHub Releases page, start PostgreSQL + Kafka (`docker compose up -d postgres kafka`), and run:

```bash
java -jar outbox-pulse-<version>.jar \
  --DB_URL=jdbc:postgresql://localhost:5432/outbox_pulse \
  --DB_USER=postgres \
  --DB_PASSWORD=postgres \
  --KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

---

## 3. Live Project URL Deployment

### Option A: Render (Blueprint via `render.yaml`)
1. Push your repository to GitHub.
2. In the Render Dashboard, click **New → Blueprint** and select `Shashank-singh2002/outbox-pulse`.
3. Render provisions `outbox-pulse-db` (PostgreSQL) and the `outbox-pulse` Docker web service using `render.yaml`.
4. Set `KAFKA_BOOTSTRAP_SERVERS` to your managed Kafka broker (e.g., Redpanda Cloud / Confluent Cloud / Upstash), or temporarily set `OUTBOX_RELAY_ENABLED=false` and `OUTBOX_CONSUMER_ENABLED=false` if deploying database-only first.
5. Once live, verify `https://<your-render-url>/api/v1/health`.

### Option B: Railway / Fly.io
- Both platforms support the included `Dockerfile` directly.
- Provision a PostgreSQL plugin/database and supply `PORT`, `DB_URL` (`jdbc:postgresql://...`), `DB_USER`, `DB_PASSWORD`, and `KAFKA_BOOTSTRAP_SERVERS`.
- Health check path: `/api/v1/health`.

### Option C: Docker Hub
Build and push the multi-stage image:

```bash
docker build -t <your-dockerhub-user>/outbox-pulse:latest .
docker push <your-dockerhub-user>/outbox-pulse:latest
```
