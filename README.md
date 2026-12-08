# Tracer
This is a span ingestion server (tracer) that receives spans of request from different services and operation and saves them for querying. It preserves the order spans and ensures no loss of spans. 

## Architecture

![image](/architecture.png)

## Components

1. Emitter: The emitter comprises of workers which generates spans and post them to the ingestion server. Number of workers can be configure and aids in load testing and improving the trace. It also unorders some percentage of spans to ensure the tracer keeps the ordering on ingest. Configuration options of the emitter: 
TARGET_URL: Ingestion server url
WORKERS: number of workers
DURATION: how long the emitter would run before the verifier is run
WINDOW_SECONDS: how long a span should last before being considered old. Should match the same in the ingestion server
OUT_OF_ORDER_PROB: Percentage of parent/child spans mis ordering
BATCH_SIZE: how may spans a worker sends per post request 
RATE_PER_WORKER: Number of request the emitter sends. It uses poisson open model to send request so it models real world behavior. it also has step/spike to occassionally overload the server
VERIFY: If the verifier should run or not

2. Verifier: The verifier checks what the emitter sent against what the ingestion server returned. It detects loss of spans or out of ordering in the spans saved on the ingestion server

3. Evictor: The eviction service is a background job that removes old spans from the db. This is useful to avoid leaving unwanted spans since only the most recent traces are useful in a software system to analyse failures and wrong behaviours. This mirrors how [Grafana Tempo's Compactor](https://grafana.com/docs/tempo/latest/reference-tempo-architecture/components/compaction/) and [Jaeger's Index Cleaner](https://www.jaegertracing.io/docs/2.23/operations/tools/) remove outdated trace blocks and indices.

## Technology Stack
Emitter: Golang
Verifier: Golang
Ingestion Server: Java, Spring boot, Jakarta Persitence API
Evictor: Spring boot Scheduler

## Prerequisites

| Requirement | Notes |
|---|---|
| Java 25 | Required to build and run the ingestion server (see `pom.xml`) |
| Maven | The Maven Wrapper (`./mvnw`) is included, so no separate install is required |
| PostgreSQL | The server persists spans to PostgreSQL. Run it locally or with `docker compose up -d postgres` |
| Docker & Docker Compose | Needed to run PostgreSQL and the emitter/verifier tools |
| Go 1.26+ | Only if you want to build/run the emitter from source instead of Docker |

## Getting Started

1. Start PostgreSQL:

   ```bash
   docker compose up -d postgres
   ```

2. Build and run the ingestion server:

   ```bash
   ./mvnw spring-boot:run \
     -Dserver.port=8080 \
     -Deviction.window.seconds=60
   ```

   Database credentials default to `tracer`/`tracer` on `jdbc:postgresql://localhost:5432/tracer` and can be overridden with `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, and `SPRING_DATASOURCE_PASSWORD`.

3. Verify the server is healthy:

   ```bash
   curl http://localhost:8080/health
   # -> All good
   ```

4. Start the emitter to send spans:

   The emitter (`./emitter`) generates synthetic traces and POSTs them to the ingestion server. Run it against your running API:

   ```bash
   cd emitter
   docker compose --profile tools run --rm emitter
   ```

   Make sure `TARGET_URL` points at your API (use `http://host.docker.internal:8080` from inside Docker on macOS/Windows, or your host's IP on Linux). `WINDOW_SECONDS` must match the ingestion server's `eviction.window.seconds`.

5. Query traces to verify spans were ingested:

   ```bash
   curl http://localhost:8080/traces
   ```

   When `VERIFY=true`, the emitter also runs a verifier that compares what it sent against what the API returned and reports any missing spans or ordering issues.

## Configuration

The ingestion server is a Spring Boot application configured in `src/main/resources/application.properties`. Values can be overridden with environment variables or `-D` flags at runtime.

| Property | Environment variable / flag | Default | Description |
|---|---|---|---|
| `spring.datasource.url` | `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/tracer` | PostgreSQL JDBC URL |
| `spring.datasource.username` | `SPRING_DATASOURCE_USERNAME` | `tracer` | Database username |
| `spring.datasource.password` | `SPRING_DATASOURCE_PASSWORD` | `tracer` | Database password |
| `eviction.window.seconds` | `-Deviction.window.seconds` | `60` | Rolling window in seconds; spans older than this are evicted |
| `server.port` | `-Dserver.port` | `8080` | HTTP port the server listens on |

Example:

```bash
./mvnw spring-boot:run \
  -Dserver.port=8080 \
  -Deviction.window.seconds=120
```

The database schema (`src/main/resources/schema.sql`) is initialized automatically on boot (`spring.sql.init.mode=always`), creating the `traces` and `spans` tables.

## API

Base URL: `http://localhost:8080`

### Health

`GET /health`

Returns `"All good"` when the server is running.

### Ingest spans

`POST /spans`

Body:

```json
{
  "spans": [
    {
      "trace_id": "string (UUID)",
      "span_id": "string (UUID)",
      "parent_span_id": "string (UUID, optional)",
      "service": "string",
      "operation": "string",
      "start_time": 0,
      "end_time": 0,
      "status": "ok",
      "tags": {}
    }
  ]
}
```

- `start_time` and `end_time` are Unix nanoseconds.
- `status` is `"ok"` or `"error"`.
- `parent_span_id` may be omitted or `null` for root spans.
- Spans outside the rolling eviction window are discarded on ingest.

Response: `200 OK` with body `"We might be back"` (or `"Span is empty"` when no spans are provided).

### List traces (rolling window)

`GET /traces?limit=1000&offset=0`

Returns traces whose start time falls within the rolling eviction window, newest first:

```json
{
  "traces": [
    {
      "trace_id": "UUID",
      "root_service": "checkout",
      "root_operation": "place_order",
      "span_count": 3,
      "duration_ms": 120,
      "start_time": 1735689600000000000,
      "status": "ok"
    }
  ],
  "total": 42
}
```

- `limit` defaults to `1000`, `offset` defaults to `0`.
- `total` is the number of traces in the window before pagination.

### List all traces

`GET /traces/all?limit=1000&offset=0`

Returns all traces regardless of the rolling window, newest first. Same response shape as `GET /traces`.

### Get a single trace

`GET /traces/{traceId}`

Returns the full ordered span tree for a trace, or `404` when not found:

```json
{
  "spans": [
    {
      "trace_id": "UUID",
      "span_id": "UUID",
      "parent_span_id": "UUID",
      "service": "checkout",
      "operation": "place_order",
      "start_time": 0,
      "end_time": 0,
      "status": "ok",
      "tags": {}
    }
  ]
}
```

Spans are ordered as a depth-first tree starting from root spans.

### All spans

`GET /spans`

Returns every ingested span:

```json
{
  "length": 128,
  "spans": [ ... ]
}
```

### Eviction control

`POST /eviction/disable` — stop background eviction

`POST /eviction/enable` — resume background eviction

`GET /eviction/status` — returns `{ "evictionEnabled": true }`
