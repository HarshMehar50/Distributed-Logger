# Distributed Logger: plan

## Core design

Services (log client) -> collector API -> Kafka -> consumer -> PostgreSQL -> search API

- **Kafka is the buffer.** It absorbs spikes and keeps accepted logs while the database is down.
- **Delivery is at-least-once.** Kafka may redeliver an event, so clients give each event an ID and
  the database stores each ID once.
- **Logging never blocks a service.** The client has a bounded buffer. When it is full, events are
  dropped and counted.

## PRs

| PR | What it includes | Done when | Status |
|---|---|---|---|
| **1. Foundation** | Maven modules, Docker Compose, event model, database schema, CI | The server starts and connects to Kafka and Postgres | Built and tested locally |
| **2. Ingestion** | Batch endpoint, validation, size limits, Kafka producer | A posted batch appears in Kafka | |
| **3. Storage** | Batch consumer, bulk insert, deduplication, retries, dead-letter topic | Stopping Postgres mid-run causes no loss or duplicates | |
| **4. Search** | Filters, cursor pagination, indexes, trace lookup | Logs can be queried by any filter | |
| **5. Client library** | Logback appender, batching, bounded buffer, retry, trace ID propagation | Two demo services share a trace ID in search | |
| **6. Operations, demo and docs** | Retention job, metrics, health checks, end-to-end tests, small load test, full Compose setup, README | Old logs are deleted, and one command runs the whole demo | |

## Out of scope for now

Live tail, Elasticsearch, alerting, a full UI, multi-tenancy, custom replication or consensus,
Kubernetes.

## Modules

| Module | Contents |
|---|---|
| `common` | The log event, shared by the other two |
| `client` | The Logback appender (empty until PR 5) |
| `server` | Collector, consumer and search, in one Spring Boot app |

## Running locally

Needs JDK 21 (`JAVA_HOME`) and Docker.

```
docker compose up -d --wait
./mvnw -pl server -am spring-boot:run    # http://localhost:8091/actuator/health
./mvnw verify                            # tests start their own Kafka and Postgres
```
