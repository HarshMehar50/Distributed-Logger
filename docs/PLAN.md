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
| **2. Ingestion** | Batch endpoint, validation, size limits, Kafka producer | A posted batch appears in Kafka | Built and tested locally |
| **3. Storage** | Batch consumer, bulk insert, deduplication, retries, dead-letter topic | Stopping Postgres mid-run causes no loss or duplicates | Built and tested locally |
| **4. Search** | Filters, cursor pagination, indexes, trace lookup | Logs can be queried by any filter | Built and tested locally |
| **5. Client library** | Logback appender, batching, bounded buffer, retry, trace ID propagation | Two demo services share a trace ID in search | Built and tested locally |
| **6. Operations, demo and docs** | Retention job, metrics, health checks, end-to-end tests, small load test, full Compose setup, README | Old logs are deleted, and one command runs the whole demo | |

## Out of scope for now

Live tail, Elasticsearch, alerting, a full UI, multi-tenancy, custom replication or consensus,
Kubernetes.

## Modules

| Module | Contents |
|---|---|
| `common` | The log event, shared by the client and the server |
| `client` | The Logback appender and trace ID support that services add |
| `server` | Collector, consumer and search, in one Spring Boot app |
| `demo` | Two small services, `orders` and `payments`, that use the client |

## Running locally

Needs JDK 21 (`JAVA_HOME`) and Docker.

```
docker compose up -d --wait
./mvnw -pl server -am spring-boot:run    # http://localhost:8091/actuator/health
./mvnw verify                            # tests start their own Kafka and Postgres
```

## Sending logs

`POST /logs` takes a batch and answers 202 once Kafka has stored all of it:

```json
{"events": [{
  "id": "0b0e7a0c-3f0e-4c39-9d0c-5b7a3c1f2d11",
  "timestamp": "2026-01-01T12:00:00Z",
  "level": "ERROR",
  "service": "orders",
  "instance": "orders-1",
  "message": "Payment failed",
  "traceId": "abc123",
  "stackTrace": null,
  "attributes": {"orderId": "42"}
}]}
```

`traceId`, `stackTrace` and `attributes` are optional. Levels are `TRACE`, `DEBUG`, `INFO`, `WARN` and
`ERROR`. The size limits of each field are in `LogEventLimits`.

| Status | Meaning | What the client should do |
|---|---|---|
| 202 | All events are stored in Kafka | Nothing |
| 400 | An event is invalid, so none were accepted. `errors` lists up to 20 problems | Fix it, do not retry |
| 411, 413 | No `Content-Length`, or a body over the limit | Send smaller batches |
| 503 | Kafka did not store everything | Send the same batch again, with the same IDs |

After a 503 some of the events may be in Kafka already. Sending them again is safe because each ID is
stored once.

| Setting | Default | Meaning |
|---|---|---|
| `logger.ingest.max-events` | 1000 | Events in one batch |
| `logger.ingest.max-body-size` | 5MB | Size of one request |

## Storing logs

Every server also reads from Kafka and writes to PostgreSQL. All servers share the work: start another
one and Kafka gives it some of the partitions; if one dies, the others take over its partitions.

- **Nothing is lost:** Kafka is told that a batch is done only after the database has stored it.
- **Nothing is stored twice:** an event ID that is already in the table is ignored.
- **Database down:** the batch is tried again until it succeeds, with pauses of 1 to 30 seconds.
  Each failed attempt is logged. `POST /logs` keeps working in the meantime, because it only needs Kafka.
- **Events that can never be stored**, such as invalid JSON, go to the topic `log-events-dlt`. The
  headers `source` and `reason` say where the event came from and what was wrong. The rest of the batch
  is stored as usual.
- **Text PostgreSQL cannot store** (the character U+0000, or half an emoji) is replaced by U+FFFD.

Kafka keeps events for 7 days by default, so a longer database outage would lose logs.

To see the events that were set aside:

```
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic log-events-dlt --from-beginning --formatter-property print.headers=true
```

To see how far behind the consumers are (`LAG`):

```
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group log-storage
```

| Setting | Default | Meaning |
|---|---|---|
| `spring.kafka.listener.concurrency` | 3 | Consumers in each server |
| `logger.topic.partitions` | 3 | The most consumers that can work at once, over all servers |

## Searching logs

`GET /logs` returns events, newest first. All parameters are optional and can be combined:

| Parameter | Meaning |
|---|---|
| `service` | Exact name |
| `level` | One or more, such as `level=WARN,ERROR` |
| `from`, `to` | ISO times, such as `2026-01-01T12:00:00Z`. Includes `from` but not `to` |
| `traceId` | Exact ID |
| `text` | Anywhere in the message, ignoring case. At least three characters to be fast |
| `limit` | 1-200 events per page, default 50 |
| `cursor` | The `nextCursor` of the previous page, with the same other parameters. It is null on the last page |

```
curl "http://localhost:8091/logs?service=orders&level=ERROR&text=payment"
```

`GET /traces/{traceId}` returns everything logged for one request, oldest first and across all
services. It shows up to 1,000 events, and `truncated` says whether there are more.

A search is stopped after `logger.search.timeout` (10 seconds) and answered with 503, so that it cannot
keep the database busy. New events can be found about a second after they were sent.

## Using the client in a service

Services keep logging as usual, with `log.info(...)`. To send their logs here:

1. Run `./mvnw install -DskipTests` once, and add the dependency:

   ```xml
   <dependency>
       <groupId>org.example</groupId>
       <artifactId>distributed-logger-client</artifactId>
       <version>0.0.1-SNAPSHOT</version>
   </dependency>
   ```

2. Add the appender to `logback-spring.xml`. `demo/src/main/resources` has a complete example.

   ```xml
   <appender name="LOG_SERVER" class="org.example.distributedlogger.client.DistributedLoggerAppender">
       <url>http://localhost:8091</url>
       <service>orders</service>
   </appender>
   ```

| Setting | Default | Meaning |
|---|---|---|
| `url` | `http://localhost:8091` | The log server |
| `service` | none, required | Name of the service |
| `instance` | host name and process ID | Which copy of the service |
| `bufferSize` | 16MB | Memory for events that wait to be sent |
| `lingerMillis` | 500 | Wait for more events before sending some |
| `shutdownMillis` | 5000 | How long stopping may be delayed to send the last events |

- **Logging never waits for the log server.** While it is down, events wait in memory and are sent later.
  When the buffer is full, new events are dropped. How many is logged once the server is back.
- **Events in memory are lost if the service crashes**, so the last half second may be missing.
- **Problems with sending** are printed to the console (stderr), once when they start and once when they end.
- The name of the logger, the thread, MDC values and `addKeyValue` values are sent as attributes. Text
  that is too long for the server is cut.

### Trace IDs

In Spring Boot web services this needs no setup. Each request gets the ID from its `X-Trace-Id` header,
or a new one, and the response has it too. Calls made with an injected `RestClient.Builder` pass it on.

- For a `RestTemplate`, or a `RestClient` from `RestClient.create()`, add a `TraceIdInterceptor`.
- The ID belongs to the thread. Work handed to another thread (`@Async`, executors) is logged without it,
  unless the MDC is copied.

## Trying the demo

```
docker compose up -d --wait
./mvnw package -DskipTests
java -jar server/target/distributed-logger-server-0.0.1-SNAPSHOT.jar
java -jar demo/target/distributed-logger-demo-0.0.1-SNAPSHOT.jar
java -jar demo/target/distributed-logger-demo-0.0.1-SNAPSHOT.jar --spring.application.name=payments --server.port=8102
```

Each `java` command needs its own terminal, and Java 21. Then order something. Order 13 always fails:

```
curl -i -X POST http://localhost:8101/orders/13
curl http://localhost:8091/traces/<the X-Trace-Id of the response>
```
