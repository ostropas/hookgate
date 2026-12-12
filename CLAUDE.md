# HookGate

ASP.NET Core (.NET 10) webhook ingestion gateway. It accepts signed webhooks from several providers for several tenants, verifies and deduplicates them, stores each one durably in PostgreSQL together with an outbox record, publishes it to Kafka and delivers it to subscribers with retries and a dead-letter queue. A portfolio project: correctness, explicit trade-offs and measured numbers matter more than feature count.

[README.md](README.md) is the reference for architecture, trade-offs, configuration and benchmark results. Read the relevant section before changing behaviour, and update it in the same change.

## Commands

- Build: `dotnet build` (solution `HookGate.slnx`; warnings are errors).
- Test: `dotnet test`. Tests run on Microsoft.Testing.Platform (set in `global.json`). Integration tests start PostgreSQL and Kafka (and later Redis) in Testcontainers, so Docker must be running. Unit tests only: `dotnet test --project tests/HookGate.UnitTests`. Add or update a test with every behaviour change.
- Run against local infrastructure: `docker compose up -d --wait postgres kafka`, then `dotnet run --project src/HookGate.Api` (Development, `http://localhost:8080`) and `dotnet run --project src/HookGate.Worker` (health on `http://localhost:8081`, Kafka at `localhost:9094`).
- Full stack: `docker compose up -d --build --wait`, then `curl localhost:8080/health/ready` and `curl localhost:8081/health/ready`.
- Production stack on local Docker: `deploy/smoke.sh` deploys it through `deploy/deploy.sh` behind Caddy, checks it from outside and tests the rollback. Needs ports 80 and 443 free.
- New migration: `dotnet tool restore`, then `dotnet ef migrations add <Name> --project src/HookGate.Infrastructure --startup-project src/HookGate.Infrastructure --output-dir Persistence/Migrations`. `Database:MigrateOnStartup` applies migrations when the API starts; it is on in Development and in `compose.yaml`.

Configuration comes from `appsettings*.json`, environment variables (`ConnectionStrings__Postgres`, `Ingestion__SignatureTolerance`, …) and, in Development, `dotnet user-secrets`. Every options class is validated at startup; a bad value stops the process instead of failing the first request.

## Layout

| Path | What it is | Status |
|---|---|---|
| `src/HookGate.Api` | HTTP host: ingestion endpoints, admin API (Entra ID bearer tokens), health checks | exists |
| `src/HookGate.Core` | No ASP.NET or infrastructure dependencies: models, HMAC verification, timestamp window, provider definitions, interfaces | exists |
| `src/HookGate.Hosting` | Shared by both hosts: `DatabaseOptions`, the `NpgsqlDataSource`, health endpoints | exists |
| `src/HookGate.Infrastructure` | EF Core `DbContext` and migrations, hot-path SQL, monthly partitions and retention, outbox publisher, Kafka producer, topic and consumer, fan-out, delivery executor and the subscribers' `HttpClient`, Redis | exists; Redis at 5 |
| `src/HookGate.Worker` | Hosted services: outbox publisher, fan-out consumer, delivery executor, partition and retention maintenance | exists |
| `tests/HookGate.UnitTests` | xUnit v3, no I/O | exists |
| `tests/HookGate.IntegrationTests` | `WebApplicationFactory` plus Testcontainers; one container per assembly via `AssemblyFixture`. The Worker is referenced with the alias `worker` (both hosts have a top-level `Program`) | exists |
| `bench/HookGate.Benchmarks` | BenchmarkDotNet for the hot path | stage 7 |
| `load/k6` | k6 scenarios, run with `docker run grafana/k6` | stage 7 |
| `deploy/` | `compose.prod.yaml`, `caddy/Caddyfile`, `deploy.sh` (deploy with rollback), `smoke.sh` and `.env.example` for the VPS; Helm chart and Argo CD application at stage 9 | exists |
| `.github/workflows` | `ci.yml`, `ai-review.yml`, `deploy.yml` | exists |

Dependencies point inwards: `Api` and `Worker` → `Hosting` and `Infrastructure` → `Core`. `Core` never references ASP.NET Core, EF Core, Npgsql, Kafka or Redis.

Ingestion path: `POST /webhooks/{provider}/{tenant}` → read raw body (size-limited) → resolve tenant secrets → verify timestamp window and HMAC → one transaction: insert dedup key (no row inserted means a duplicate) + insert webhook + insert outbox row → `202`. Publish path (Worker): `LISTEN` wake-up or poll → claim due rows with `FOR UPDATE SKIP LOCKED` and a lease in one statement → produce to Kafka outside any transaction → wait for the broker's acknowledgement → mark rows published, or schedule a retry or park them, only where the lease is still this publisher's. Fan-out path (Worker): consume → insert one delivery per active subscription, due immediately (`ON CONFLICT DO NOTHING`) → commit the Kafka offset. Delivery path (Worker): `LISTEN` wake-up or poll → claim due deliveries with `FOR UPDATE SKIP LOCKED` and a lease → signed POST to the subscriber through the resilience pipeline → record attempt and release the lease → delivered, a retry scheduled with backoff, or dead-letter.

## Invariants

- **Verify before anything else.** The signature is computed over the raw body bytes exactly as received, before any JSON parsing, and compared with `CryptographicOperations.FixedTimeEquals`. A failed check returns the same `401` whatever the cause (unknown tenant, bad signature, stale timestamp), so responses don't leak which part was wrong.
- **Up to two active secrets per tenant and provider.** During rotation a signature is accepted if it matches either one.
- **No success response before commit.** The deduplication key, the webhook row and its outbox row are written in one PostgreSQL transaction; the request returns `2xx` only after that commit. Kafka is never on the request path.
- **The unique index `(tenant_id, provider, delivery_id)` is the source of truth for deduplication.** It lives on its own key table, `webhook_keys`, that is not partitioned: a unique index on the time-partitioned `webhooks` table would have to include the partition key. The key is inserted with `ON CONFLICT DO NOTHING`, never checked first and inserted after. Redis is only a fast pre-check: the request reads the key before the transaction and writes it only after the commit, with an expiry shorter than the retention of the keys in PostgreSQL. Never `SET NX` before the transaction: if it then fails, the provider's retry is taken for a duplicate and the webhook is lost. If Redis is down or misses, the index decides; a duplicate is answered with `200` and not stored again.
- **Progress is recorded after the work is durable.** The publisher marks an outbox row published only after the broker has acknowledged the message (`acks=all`, idempotent producer), and never holds a transaction open while it waits. The fan-out consumer commits a Kafka offset only after the delivery rows for that event are committed in PostgreSQL; offset auto-commit stays off. The other order loses events on a crash; this order only repeats them.
- **Every delivery attempt runs from PostgreSQL.** The Kafka consumer only fans out; it never calls a subscriber. One executor makes first attempts and retries alike from the delivery rows. It claims a row with a lease in a short transaction, sends the request outside any transaction, and writes the outcome only if the lease is still its own. The lease is longer than the total timeout of one attempt.
- **At-least-once, not exactly-once.** The outbox may publish a row twice and the dispatcher may deliver an event twice. Every event carries a stable id; consumers and our own handlers must be idempotent on it.
- **Two retry layers, never more.** Polly (the standard resilience handler) retries within one delivery attempt, for seconds, and its total timeout stays well below the lease an executor holds on a delivery. Retries with backoff over minutes to hours and the dead-letter queue live in PostgreSQL, so they survive Worker restarts. Don't add retries anywhere else on the delivery path.
- **The admin API only validates tokens; it never issues them.** Tokens come from Microsoft Entra ID; issuer, audience, signature (keys from OIDC discovery) and lifetime are all validated. Every admin endpoint requires an authorization policy based on the app roles `admin` or `viewer`; there is no anonymous admin endpoint.
- **Subscriber URLs are untrusted.** Outgoing requests go only to `https` URLs, and the address is checked when the connection is made, in the handler's connect callback: anything that is not a public address is refused, redirects are not followed, no environment proxy is used. `Delivery:AllowPrivateNetworks` exists for tests and local runs and is never set in `deploy/`.
- **Every outgoing request is signed.** Standard Webhooks headers (`webhook-id`, `webhook-timestamp`, `webhook-signature`) with the subscription's secret, signed again on every attempt; up to two active secrets per subscription, as for incoming webhooks.
- **Trace context crosses the broker.** `traceparent` goes into Kafka message headers on produce and is restored on consume. The fan-out consumer stores it on each delivery row, so attempts continue the same trace.
- **Ingestion is rate limited before anything else.** A token bucket per client address and a concurrency limit for all clients run before the body is read or the database is touched. `X-Forwarded-For` counts only from `ForwardedHeaders:KnownNetworks`, the proxy's network; never trust it from anywhere else, and with no known network forwarding stays off.
- **A rollback changes images, never the schema.** The API migrates on start and nothing reverts a migration, so every migration must work with the release before it: expand first, contract one release later.
- **Time comes from `TimeProvider`.** No `DateTime.UtcNow` in code that makes decisions; tests use a fake clock. Stored times are UTC (`timestamptz`).
- **Errors are problem details.** A `500` never carries exception details in its body.
- **Never log secrets or webhook bodies.** Log tenant, provider, delivery id and outcome.

## Conventions

Follow these unless the task is to change them:

- Minimal APIs grouped with `MapGroup`, no controllers.
- Options classes with DataAnnotations, a source-generated `[OptionsValidator]` and `ValidateOnStart()`.
- Logging through `ILogger` with source-generated `[LoggerMessage]` methods in a `Log` class per area; message templates with named placeholders, never string interpolation. JSON console output outside Development.
- PostgreSQL through EF Core for the admin side and migrations; raw SQL or Dapper on the hot path only where a benchmark shows it pays off. Schema changes only through new EF Core migrations; partitioning and `LISTEN/NOTIFY` triggers go in migrations as raw SQL.
- Kafka through `Confluent.Kafka` directly, no MassTransit.
- Calls to subscribers through a named `HttpClient` from `IHttpClientFactory` (the executor is a singleton, so not a typed client) with `AddStandardResilienceHandler` from `Microsoft.Extensions.Http.Resilience` (timeout, retry with jitter, circuit breaker).
- Admin authentication with `AddJwtBearer`, `Authority` and `Audience` from validated options, pointing at Microsoft Entra ID. No login endpoints, no token issuing, no identity container. Integration tests sign tokens with a test key by overriding the JwtBearer options; local development uses `dotnet user-jwts`. Entra ID is never needed in tests or CI.
- `System.Threading.Channels` for in-process queues; no hand-written object pools.
- Tests hit real PostgreSQL, Kafka and Redis in Testcontainers, not in-memory fakes of the database.
- Package versions live only in `Directory.Packages.props` (central package management). Shared build settings live in `Directory.Build.props`.
- Types are `internal sealed` unless something outside the assembly needs them. Test names read as sentences: `Ready_is_unavailable_when_postgres_is_unreachable`.
- Comments: as few as possible. Write one only where the code cannot show why: a non-obvious constraint, a workaround, or a deliberate choice someone would otherwise "fix". Don't restate what the code does, don't add XML doc comments to internal types or self-explanatory members, and don't add section banners. Names and tests carry the explanation; architecture and trade-offs go in the README.
- Code, comments, README and commit messages are in English.

## Ask before changing

- The public ingestion contract: paths, signature and timestamp headers, status codes, problem-details body.
- A migration that is already committed. Add a new migration instead of editing an old one.
- NuGet packages and their versions.
- `Dockerfile`, `compose.yaml`, `deploy/` and `.github/`.
- Anything on the VPS: firewall, users, Caddy, secrets. Deploy only through `deploy.yml`.
- Creating a GitHub repository, pushing, or making the repository public.

Never commit `.env` files, user secrets, real provider secrets or JWT signing keys. Test secrets live in test code or the compose file and are marked as such.

## Git

- Stage 1 lands on `main`. Each later stage gets its own branch (`stage/2-ingestion`, …) and is merged into `main` through a pull request when `dotnet test` and CI pass. A stage too large for one review is split into parts with a branch and pull request each: `stage/3a-publish`, `stage/3b-delivery`, `stage/3c-deploy`.
- After an implementation, refactor or multi-file fix, run the `code-review` agent (`.claude/agents/code-review.md`) before committing; `/code-review` runs the same review. For changes to signature checks, secrets, authentication, the outbox transaction or deduplication, run it once more with `model: sonnet` and list first the findings both runs raised. Review output is a proposal: show it to the user and apply nothing unasked.
- Commit in small, meaningful steps. Subjects are one imperative sentence without a prefix, for example "Verify HMAC signatures over the raw request body".

## CI/CD and hosting

Pipelines run on GitHub Actions; the system runs on one rented VPS.

- `ci.yml`, on pull requests and pushes to `main`: build, unit and integration tests (Testcontainers on GitHub-hosted runners), compose smoke test, and `deploy-smoke`, which runs `deploy/smoke.sh`. After all of them pass on a push to `main`, `publish` pushes the `api` and `worker` images to GHCR, tagged only with the full commit SHA.
- `ai-review.yml`, on pull requests: one AI review comment, updated per push; non-blocking unless `AI_REVIEW_BLOCKING` is set. Needs the `GEMINI_API_KEY` secret.
- `deploy.yml`, on a `v*` tag or a manual run, through the GitHub Environment `production` with required approval. It checks that the commit is on `main` and both images exist, copies `deploy/` of that commit to `releases/<sha>/` over SSH, and runs that release's `deploy.sh <sha>` on the VPS. It pulls the images, starts the stack with that release's files, waits for `/health/ready` of the API and the Worker and for the route through Caddy, and otherwise rolls back to the release in `state/current` with its own files. CD never builds; it only deploys an image built by CI from a commit that passed every check.
- VPS: Docker Compose behind Caddy with automatic HTTPS. Only ports 22, 80 and 443 are open; PostgreSQL, Kafka, Redis and Grafana are never exposed publicly. A dedicated `deploy` user without sudo; its SSH key lives only in the `production` environment secrets. Application secrets live in a `.env` on the server with mode `600`, never in the repository.
- Memory: the VPS has 4 GB. Apache Kafka in KRaft mode on one node with the heap capped at 512 MB, not Redpanda. Every container has a memory limit in `deploy/compose.prod.yaml`; the budget is in the README and its figures are estimates until measured at the first deploy.
- No self-hosted runners: the repository is public, and code from a fork's pull request must never run on the server.
- Stage 9 moves the VPS to single-node k3s with a Helm chart in `deploy/` synced by Argo CD. Compose stays for local development.

## Roadmap

Stages in the agreed order. Update the status when a stage is merged.

| Stage | Scope | Status |
|---|---|---|
| 1 | Solution, Minimal API, validated options, logging, health checks, Compose, CI | done |
| 2 | Ingestion: per-provider endpoints, HMAC with two active secrets, timestamp window, dedup, webhook and outbox in one transaction, time-partitioned webhooks table | done |
| 3a | Publishing: Worker host, Kafka in Compose, outbox publisher with `NOTIFY` wake-up, rows marked published only after the broker's acknowledgement, event envelope with trace context | done |
| 3b | Delivery: subscriptions and fan-out consumer (offsets committed only after the delivery rows are stored), delivery executor working from PostgreSQL with a lease, a named `HttpClient` with the standard resilience handler per subscriber host, signed outgoing requests, SSRF protection, scheduled retries with backoff, dead letters as a status on the delivery row, retention jobs | done |
| 3c | Protection and deployment: in-process rate limit on ingestion (`429`), images in GHCR, `deploy/compose.prod.yaml` with per-container memory limits, Caddy, deploy script with rollback and `deploy.yml`, all verified against local Docker | done |
| 3d | First deploy to the VPS and measured memory in the README; PostgreSQL backups before real traffic | next, waits for a VPS |
| 4 | Admin API secured by Microsoft Entra ID (bearer tokens, app roles `admin` and `viewer`): tenants, providers, subscriptions, secret rotation, deliveries, replay | planned |
| 5 | Redis: tenant config and secret cache with invalidation from the admin API, deduplication pre-check (read before the transaction, written only after the commit), distributed rate limiting | planned |
| 6 | Observability: OpenTelemetry traces across Kafka, metrics, `grafana/otel-lgtm` | planned |
| 7 | Performance: BenchmarkDotNet and k6, numbers and hardware in the README | planned |
| 8 | Optional: ClickHouse reading Kafka through the Kafka table engine, Grafana dashboard | optional |
| 9 | Optional: k3s, Helm chart and Argo CD on the VPS | optional |
