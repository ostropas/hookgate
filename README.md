# HookGate

A webhook ingestion gateway on .NET 10. It accepts signed webhooks from several providers for several tenants, verifies and deduplicates them, stores each one durably in PostgreSQL, publishes it to Kafka and delivers it to subscribers with retries and a dead-letter queue.

The point of the project is the hard parts of ingestion done properly: a success response only after a durable commit, signature checks that don't leak timing, deduplication that survives retries and replica races, delivery semantics stated honestly, and performance claims backed by measurements.

> **Status:** stages 1 and 2 of 7 are done: the skeleton and ingestion. Publishing and delivery are next. Sections marked *planned* describe the agreed design, not code that exists yet. See [Roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    P[Webhook providers] -->|signed POST| API[HookGate.Api]
    O[Operator] -->|admin REST, Entra ID token| API
    API <-->|cache, dedup pre-check, rate limits| R[(Redis)]
    API -->|dedup key + webhook + outbox row, one transaction| PG[(PostgreSQL)]
    PG -->|LISTEN/NOTIFY, SKIP LOCKED| W[HookGate.Worker]
    W <-->|publish / consume| K[(Kafka)]
    W -->|HTTP, resilience pipeline| S[Subscribers]
    W -->|attempts, statuses, dead-letter| PG
    K -.->|phase 2: Kafka engine| CH[(ClickHouse)]
```

**Ingestion** (`HookGate.Api`): `POST /webhooks/{provider}/{tenant}` reads the raw body with a size limit, checks the signature headers and the timestamp window, resolves the tenant's secrets, verifies the HMAC, and writes the deduplication key, the webhook and an outbox row in one PostgreSQL transaction. A delivery id that is already stored makes the request a duplicate, and nothing is written again. Only after the commit does it answer `202`. The exact contract is in [Ingestion contract](#ingestion-contract).

**Publishing** (`HookGate.Worker`, *planned*): the outbox publisher wakes on `NOTIFY` (with a slow poll as a safety net), claims rows with `SELECT … FOR UPDATE SKIP LOCKED` so several replicas can run side by side, produces them to Kafka and marks them published.

**Delivery** (`HookGate.Worker`, *planned*): the dispatcher consumes events, POSTs them to subscriber endpoints through a typed `HttpClient` with a resilience pipeline, records every attempt, schedules retries with exponential backoff in PostgreSQL and moves events that keep failing to a dead-letter table, from which an operator can replay them through the admin API.

**Administration** (`HookGate.Api`, *planned*): a REST API for tenants, providers, secret rotation, delivery history and replay. It accepts bearer tokens issued by Microsoft Entra ID and authorizes by app role.

### Modules

| Project | Responsibility | Status |
|---|---|---|
| `src/HookGate.Api` | HTTP host: ingestion, health checks; admin API from stage 4 | in use |
| `src/HookGate.Core` | Models, HMAC verification, timestamp window, provider definitions. No ASP.NET or infrastructure dependencies, so the hot path can be unit-tested and benchmarked in isolation | in use |
| `src/HookGate.Infrastructure` | EF Core and migrations, the ingest transaction, partitions; Kafka and Redis from stages 3 and 5 | in use |
| `src/HookGate.Worker` | Outbox publisher and delivery dispatcher | planned |
| `tests/HookGate.UnitTests` | Pure unit tests | in use |
| `tests/HookGate.IntegrationTests` | The real API in memory against real PostgreSQL (later Kafka and Redis) in Testcontainers | in use |

`Api` and `Worker` are separate processes: ingestion keeps accepting webhooks while Kafka or a subscriber is down, and each side scales on its own.

## Design decisions

These are the trade-offs the implementation follows. Each one is covered by tests as its stage lands.

### Durable before acknowledged

A provider that gets `2xx` will not send the webhook again, so the gateway must not lose it after answering. Publishing to Kafka inside the request would be a dual write: the database commit and the publish can each fail independently. Instead the webhook and an outbox row are committed in one PostgreSQL transaction, and the Worker publishes from the outbox afterwards. Kafka being down slows publishing, not ingestion.

### Verification that gives nothing away

The signature is computed over the raw bytes as they arrived, before anything parses them. Every failed check gets the same `401` problem document: an unknown tenant, a missing or malformed signature, a timestamp outside the window, a wrong secret. A caller can't tell a tenant that doesn't exist from a signature that doesn't match.

Timing is kept as flat as it cheaply can be. Digests are compared with `CryptographicOperations.FixedTimeEquals`. The verifier always computes two HMACs, filling the place of a missing secret with a random key made at startup, so a tenant with no secrets, with one, or with two in rotation costs the same work. The body is checked as JSON only after the signature is verified, so an unsigned request learns nothing about what the gateway would accept.

What a signature covers is the provider's choice, and GitHub's covers less than Stripe's. GitHub signs only the body: there is no timestamp, and the `X-GitHub-Delivery` id is not part of the signed content. Someone who captures one valid GitHub request can send it again under a new delivery id, and it is stored as a new webhook. Deduplication protects against a provider's retries, not against replay of a captured request; for GitHub that defence is TLS and a secret that is rotated. Stripe's timestamp is signed, so a captured request stops verifying once it leaves the window.

Up to two secrets are active per tenant and provider. A secret can have an expiry time: rotation adds the new secret and gives the old one an expiry, and until then a signature made with either is accepted. If more than two are active, the two newest count. Secrets are stored as plain text until the admin API arrives in stage 4. An HMAC needs the secret itself, so it can't be stored as a hash; encryption at rest is decided together with the admin API.

### At-least-once, not exactly-once

Every step can repeat: a provider retries after a timeout, the publisher may crash between producing a message and marking the row, the dispatcher may lose a subscriber's `200`. Kafka's exactly-once semantics cover reads and writes inside Kafka only; they can't make an HTTP call to an external subscriber happen exactly once. So the system is at-least-once end to end, every event carries a stable id, and consumers are expected to be idempotent on it. This is the same contract the large webhook providers offer.

### Why Redis when there is a unique index

The unique index on `(tenant_id, provider, delivery_id)` is the source of truth for deduplication: it is transactional and survives restarts. It sits on a table of its own, for the reason given in [Storage layout](#storage-layout). Redis `SET NX EX` sits in front of it as a cheap filter, so a burst of provider retries is rejected without opening a database transaction. Redis alone would not be enough: keys expire, can be evicted, and can be lost on failover. If Redis is unavailable, requests fall through to the index and the outcome is the same, only slower. Redis also caches tenant secrets (invalidated by the admin API) and backs a rate limiter shared by all API replicas.

### Why Kafka

Kafka keeps events after they are consumed, so a dispatcher bug can be fixed and events replayed from an offset. Consumer groups spread delivery across Worker replicas. In phase 2, ClickHouse reads the same topic through its Kafka table engine for delivery analytics without any extra .NET code. RabbitMQ would also fit a pure task queue, and per-message retries are simpler there; here replay and the second consumer weighed more. The client is `Confluent.Kafka` without an abstraction layer, so producer settings such as idempotence and `acks=all` stay visible.

### Two retry layers, on purpose

Delivery to a subscriber is retried at two levels with different jobs. Inside one attempt, the standard resilience handler from `Microsoft.Extensions.Http.Resilience` (Polly) covers blips: a per-try timeout, a few retries with jitter over seconds, and a circuit breaker so a dead subscriber isn't hammered. Its total timeout stays well below the Kafka consumer's `max.poll.interval.ms`, so a slow subscriber can't get the Worker kicked out of its consumer group. If the attempt still fails, the next try is scheduled in PostgreSQL with exponential backoff over minutes to hours, and after the last one the event moves to the dead-letter table. That state survives Worker restarts and deploys, which in-memory retries can't. Keeping the layers separate avoids multiplied retries: nothing else on the path retries.

Polly also retries `POST`. That is acceptable here because delivery is at-least-once anyway and every request carries the event id for the subscriber to deduplicate on.

### Admin authentication with Microsoft Entra ID

The admin API is a pure OAuth 2.0 resource server: `AddJwtBearer` with the Entra ID authority and audience, signing keys fetched through OIDC discovery, and authorization policies on the app roles `admin` (changes) and `viewer` (read-only). There is no login endpoint, no token issuing and no identity container to run, so the gateway holds no passwords or signing keys. Integration tests sign tokens with a test key by overriding the JwtBearer options, so neither tests nor CI need Entra ID; for local runs `dotnet user-jwts` issues development tokens with the same roles.

### Storage layout

The deliveries table is partitioned by month, so that old data can be removed by dropping whole partitions, which is instant and leaves no bloat for `VACUUM`, unlike large `DELETE`s. Dropping them on a retention schedule is *planned* for stage 3, together with the Worker; until then nothing is removed.

The API creates the partitions for the current and the next month in the background, at startup and every six hours. A default partition catches a row whose month doesn't exist yet, so a late partition never rejects a webhook. When the month is created, its rows are moved out of the default partition in the same transaction. That transaction locks the table against inserts while it runs, and gives up when it has waited two seconds for either of its two locks. So behind a long transaction that holds the default partition (a dump, for example) the partition is delayed and ingestion pauses for a few seconds per attempt, up to two for each lock, instead of queueing behind that transaction for as long as it runs; the next attempt follows a minute later. Moving the rows is not covered by the timeout: it takes as long as the default partition is large, which is why creation runs a month ahead and that partition stays near empty.

Partitioning rules out the obvious place for the deduplication index. PostgreSQL requires a unique index on a partitioned table to include the partition key, and with the receive time in the index a retry that arrives later would never collide with the original. So the key `(tenant_id, provider, delivery_id)` lives in a small table that is not partitioned. Ingestion inserts the key with `ON CONFLICT DO NOTHING` in the same transaction as the webhook and the outbox row. No inserted row means a duplicate, and when two replicas receive the same delivery at once the index decides, not a check made before the insert.

*Planned* for stage 3: keys are kept for a deduplication window that is longer than any provider's retry schedule, then deleted in small batches. The rows are narrow, so this is the one place where `DELETE` costs less than a second partitioning scheme. A redelivery that arrives after the window is stored as a new webhook. Until that job exists, keys are kept forever and a delivery id is never accepted twice.

Webhook bodies are stored as `jsonb`, with a GIN index only where the admin API searches inside them. That keeps a body queryable but not byte-identical: PostgreSQL normalizes whitespace and key order, so the provider's signature can't be checked again against the stored body and is not passed on to subscribers. A verified body that PostgreSQL can't store as `jsonb`, such as one with a `\u0000` escape or a number beyond the range of `numeric`, is answered `400`, and nothing of it is kept.

An outbox row points at its delivery by id and receive time instead of copying the body.

EF Core serves migrations and ordinary reads such as the secret lookup. The ingest transaction is hand-written SQL through Npgsql, because EF Core can't express `ON CONFLICT DO NOTHING`. It is three statements in one explicit transaction; folding them into a single round trip waits for the benchmarks of stage 7.

## Getting started

Prerequisites: .NET SDK 10.0.302 or later and Docker.

Run the whole stack:

```bash
docker compose up --detach --build --wait
```

```bash
curl http://localhost:8080/health/ready
```

Or run PostgreSQL in Docker and the API from the SDK:

```bash
docker compose up --detach postgres
```

```bash
dotnet run --project src/HookGate.Api
```

Stop and remove the stack with its data:

```bash
docker compose down --volumes
```

### Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /health/live` | The process is up. Checks no dependencies, so a database outage doesn't get healthy instances restarted. |
| `GET /health/ready` | Dependencies are reachable (PostgreSQL today). Returns `503` when they are not, so traffic is routed elsewhere. |
| `POST /webhooks/{provider}/{tenant}` | Accepts a signed webhook. See [Ingestion contract](#ingestion-contract). |

Errors are returned as RFC 9457 problem details with a `traceId`.

### Ingestion contract

`{provider}` is `github` or `stripe`. `{tenant}` is the tenant's slug: 1 to 63 lowercase letters, digits and hyphens, not starting with a hyphen. Both providers sign with HMAC-SHA256 and the tenant's secret as the key.

| Provider | Signature header | Signed content | Timestamp | Delivery id |
|---|---|---|---|---|
| `github` | `X-Hub-Signature-256: sha256=<hex>` | the raw body | none | `X-GitHub-Delivery` header |
| `stripe` | `Stripe-Signature: t=<unix seconds>,v1=<hex>` | `<t>.<raw body>` | `t`, within `Ingestion:SignatureTolerance` of server time in either direction | `id` of the event in the body |

| Status | When |
|---|---|
| `202` | The webhook is stored and committed. The body is empty. |
| `200` | This delivery id is already stored for the tenant and provider. Nothing is written. |
| `400` | The signature is valid, but the body is not JSON, can't be stored as `jsonb`, or has no usable delivery id (1 to 128 visible ASCII characters). |
| `401` | Verification failed. The response is the same for every cause. |
| `404` | Unknown provider. |
| `413` | The body is larger than `Ingestion:MaxBodyBytes`. Checked before the signature, by the declared length and again while reading, so an unsigned caller can make the gateway buffer the limit at most. |

To send a webhook to the local stack, add a secret for a tenant and sign a body with it:

```bash
docker compose exec postgres psql -U hookgate -c "INSERT INTO tenant_secrets (tenant_id, provider, secret, created_at) VALUES ('acme', 'github', 'local-test-secret', now())"
```

```bash
BODY='{"action":"opened"}'; curl -i http://localhost:8080/webhooks/github/acme -H "Content-Type: application/json" -H "X-GitHub-Delivery: $(uuidgen)" -H "X-Hub-Signature-256: sha256=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac local-test-secret -r | cut -d' ' -f1)" -d "$BODY"
```

The first call answers `202`; the same delivery id sent again answers `200`.

### Configuration

Settings come from `appsettings.json`, environment variables (use `__` as the separator, e.g. `Ingestion__MaxBodyBytes`) and, in Development, user secrets. All options are validated at startup: an invalid value stops the process with a message naming the setting.

| Setting | Default | Allowed | Meaning |
|---|---|---|---|
| `ConnectionStrings:Postgres` | none | required | PostgreSQL connection string |
| `Database:MigrateOnStartup` | `false` | `true`, `false` | Apply pending EF Core migrations before the API starts serving. On in Development and in `compose.yaml` |
| `Ingestion:SignatureTolerance` | `00:05:00` | 30 s to 1 h | How far a signed timestamp may differ from server time |
| `Ingestion:MaxBodyBytes` | `262144` | 1 KiB to 10 MiB | Largest accepted webhook body |

Logs are JSON lines on stdout outside Development and single-line text in Development.

## Testing

```bash
dotnet test
```

Unit tests need nothing. Integration tests start PostgreSQL in Docker through Testcontainers, so Docker must be running; one container is shared by the whole test assembly. Tests run on Microsoft.Testing.Platform, configured in `global.json`.

The ingestion tests send signed requests through the real API on a fake clock. They cover duplicates, concurrent copies of one delivery racing each other, secret rotation and expiry, the timestamp window at its edges, the body limit with and without `Content-Length`, and a write that fails halfway and must leave no deduplication key behind.

## CI/CD

- **CI** (`.github/workflows/ci.yml`) runs on every pull request and push to `main`: Release build with warnings as errors, all tests including Testcontainers, and a smoke test that brings up the Compose stack and waits for `/health/ready`.
- **AI review** (`.github/workflows/ai-review.yml`) runs on pull requests: Gemini reviews the diff against the invariants and conventions in `CLAUDE.md` and keeps one comment per pull request, updated on every push with which earlier problems were fixed. It is a second opinion, not a gate.
- **Deployment** (*planned*): images go to GHCR tagged with the commit SHA. A tagged release or a manual run, after approval in the `production` environment, deploys that exact image to a VPS over SSH with Docker Compose behind Caddy, and rolls back automatically if the new version does not become ready.

## Performance

Not measured yet. Stage 7 adds BenchmarkDotNet for the hot path (signature verification, serialization, the database write) and k6 load tests, with the hardware the numbers were taken on.

## Roadmap

| Stage | Scope | Status |
|---|---|---|
| 1 | Solution, Minimal API, validated options, logging, health checks, Compose, CI | done |
| 2 | Ingestion: per-provider endpoints, HMAC with two active secrets, timestamp window, dedup, webhook and outbox in one transaction, time-partitioned deliveries table | done |
| 3 | Publishing and delivery: outbox publisher → Kafka → dispatcher, typed `HttpClient` with the standard resilience handler, scheduled retries with backoff in PostgreSQL, dead-letter, statuses; images in GHCR; first deploy to the VPS | next |
| 4 | Admin API secured by Microsoft Entra ID (bearer tokens, app roles `admin` and `viewer`): tenants, providers, secret rotation, deliveries, replay | planned |
| 5 | Redis: tenant config and secret cache with invalidation, `SET NX EX` pre-check, distributed rate limiting | planned |
| 6 | Observability: OpenTelemetry traces across Kafka, metrics, Grafana | planned |
| 7 | Performance: BenchmarkDotNet and k6, numbers and hardware in this README | planned |
| 8 | Optional: delivery analytics in ClickHouse via the Kafka table engine, Grafana dashboard | optional |
| 9 | Optional: k3s, Helm chart and Argo CD on the VPS | optional |
