# HookGate

ASP.NET Core (.NET 10) webhook ingestion gateway. It accepts signed webhooks from several providers for several tenants, verifies and deduplicates them, stores each one durably in PostgreSQL together with an outbox record, publishes it to Kafka and delivers it to subscribers with retries and a dead-letter queue. A portfolio project: correctness, explicit trade-offs and measured numbers matter more than feature count.

[README.md](README.md) is the reference for architecture, trade-offs, configuration and benchmark results. Read the relevant section before changing behaviour, and update it in the same change.

## Commands

- Build: `dotnet build` (solution `HookGate.slnx`; warnings are errors).
- Test: `dotnet test`. Tests run on Microsoft.Testing.Platform (set in `global.json`). Integration tests start PostgreSQL (and later Kafka and Redis) in Testcontainers, so Docker must be running. Unit tests only: `dotnet test --project tests/HookGate.UnitTests`. Add or update a test with every behaviour change.
- Run against local infrastructure: `docker compose up -d postgres`, then `dotnet run --project src/HookGate.Api` (Development, `http://localhost:8080`).
- Full stack: `docker compose up -d --build --wait`, then `curl localhost:8080/health/ready`.
- New migration: `dotnet tool restore`, then `dotnet ef migrations add <Name> --project src/HookGate.Infrastructure --startup-project src/HookGate.Infrastructure --output-dir Persistence/Migrations`. `Database:MigrateOnStartup` applies migrations when the API starts; it is on in Development and in `compose.yaml`.

Configuration comes from `appsettings*.json`, environment variables (`ConnectionStrings__Postgres`, `Ingestion__SignatureTolerance`, …) and, in Development, `dotnet user-secrets`. Every options class is validated at startup; a bad value stops the process instead of failing the first request.

## Layout

| Path | What it is | Status |
|---|---|---|
| `src/HookGate.Api` | HTTP host: ingestion endpoints, admin API (Entra ID bearer tokens), health checks | exists |
| `src/HookGate.Core` | No ASP.NET or infrastructure dependencies: models, HMAC verification, timestamp window, provider definitions, interfaces | exists |
| `src/HookGate.Infrastructure` | EF Core `DbContext` and migrations, hot-path SQL, outbox, Kafka producer, Redis | exists; Kafka and Redis at stage 3–5 |
| `src/HookGate.Worker` | Outbox publisher and delivery dispatcher | stage 3 |
| `tests/HookGate.UnitTests` | xUnit v3, no I/O | exists |
| `tests/HookGate.IntegrationTests` | `WebApplicationFactory` plus Testcontainers; one container per assembly via `AssemblyFixture` | exists |
| `bench/HookGate.Benchmarks` | BenchmarkDotNet for the hot path | stage 7 |
| `load/k6` | k6 scenarios, run with `docker run grafana/k6` | stage 7 |
| `deploy/` | `compose.prod.yaml` and `Caddyfile` for the VPS; Helm chart and Argo CD application at stage 9 | stage 3 |
| `.github/workflows` | `ci.yml`, `ai-review.yml`, `deploy.yml` | stage 1–3 |

Dependencies point inwards: `Api` and `Worker` → `Infrastructure` → `Core`. `Core` never references ASP.NET Core, EF Core, Npgsql, Kafka or Redis.

Ingestion path: `POST /webhooks/{provider}/{tenant}` → read raw body (size-limited) → resolve tenant secrets → verify timestamp window and HMAC → one transaction: insert dedup key (no row inserted means a duplicate) + insert webhook + insert outbox row → `202`. Publish path (Worker): `LISTEN` wake-up or poll → `SELECT … FOR UPDATE SKIP LOCKED` → produce to Kafka → mark outbox row published. Delivery path (Worker): consume → POST to subscriber through the resilience pipeline → record attempt → schedule a retry with backoff in PostgreSQL or move to dead-letter.

## Invariants

- **Verify before anything else.** The signature is computed over the raw body bytes exactly as received, before any JSON parsing, and compared with `CryptographicOperations.FixedTimeEquals`. A failed check returns the same `401` whatever the cause (unknown tenant, bad signature, stale timestamp), so responses don't leak which part was wrong.
- **Up to two active secrets per tenant and provider.** During rotation a signature is accepted if it matches either one.
- **No success response before commit.** The deduplication key, the webhook row and its outbox row are written in one PostgreSQL transaction; the request returns `2xx` only after that commit. Kafka is never on the request path.
- **The unique index `(tenant_id, provider, delivery_id)` is the source of truth for deduplication.** It lives on its own key table that is not partitioned: a unique index on the time-partitioned deliveries table would have to include the partition key. The key is inserted with `ON CONFLICT DO NOTHING`, never checked first and inserted after. Redis `SET NX EX` is only a fast pre-check. If Redis is down or wrong, the index still decides; a duplicate is answered with `200` and not stored again.
- **At-least-once, not exactly-once.** The outbox may publish a row twice and the dispatcher may deliver an event twice. Every event carries a stable id; consumers and our own handlers must be idempotent on it.
- **Two retry layers, never more.** Polly (the standard resilience handler) retries within one delivery attempt, for seconds, and its total timeout stays well below the Kafka consumer's `max.poll.interval.ms`. Retries with backoff over minutes to hours and the dead-letter queue live in PostgreSQL, so they survive Worker restarts. Don't add retries anywhere else on the delivery path.
- **The admin API only validates tokens; it never issues them.** Tokens come from Microsoft Entra ID; issuer, audience, signature (keys from OIDC discovery) and lifetime are all validated. Every admin endpoint requires an authorization policy based on the app roles `admin` or `viewer`; there is no anonymous admin endpoint.
- **Trace context crosses the broker.** `traceparent` goes into Kafka message headers on produce and is restored on consume.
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
- Calls to subscribers through a typed `HttpClient` with `AddStandardResilienceHandler` from `Microsoft.Extensions.Http.Resilience` (timeout, retry with jitter, circuit breaker).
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

- Stage 1 lands on `main`. Each later stage gets its own branch (`stage/2-ingestion`, `stage/3-delivery`, …) and is merged into `main` through a pull request when `dotnet test` and CI pass.
- After an implementation, refactor or multi-file fix, run the `code-review` agent (`.claude/agents/code-review.md`) before committing; `/code-review` runs the same review. For changes to signature checks, secrets, authentication, the outbox transaction or deduplication, run it once more with `model: sonnet` and list first the findings both runs raised. Review output is a proposal: show it to the user and apply nothing unasked.
- Commit in small, meaningful steps. Subjects are one imperative sentence without a prefix, for example "Verify HMAC signatures over the raw request body".

## CI/CD and hosting

Pipelines run on GitHub Actions; the system runs on one rented VPS.

- `ci.yml`, on pull requests and pushes to `main`: build, unit and integration tests (Testcontainers on GitHub-hosted runners), compose smoke test. From stage 3 a push to `main` also publishes the `api` and `worker` images to GHCR, tagged with the commit SHA.
- `ai-review.yml`, on pull requests: one AI review comment, updated per push; non-blocking unless `AI_REVIEW_BLOCKING` is set. Needs the `GEMINI_API_KEY` secret.
- `deploy.yml`, on a `v*` tag or a manual run, through the GitHub Environment `production` with required approval. Over SSH the VPS pulls the images for that SHA, runs `docker compose -f deploy/compose.prod.yaml up -d --wait`, and rolls back to the previous SHA if `/health/ready` does not become healthy. CD never builds; it only deploys an image that CI has tested.
- VPS: Docker Compose behind Caddy with automatic HTTPS. Only ports 22, 80 and 443 are open; PostgreSQL, Kafka, Redis and Grafana are never exposed publicly. A dedicated `deploy` user without sudo; its SSH key lives only in the `production` environment secrets. Application secrets live in a `.env` on the server with mode `600`, never in the repository.
- No self-hosted runners: the repository is public, and code from a fork's pull request must never run on the server.
- Stage 9 moves the VPS to single-node k3s with a Helm chart in `deploy/` synced by Argo CD. Compose stays for local development.

## Roadmap

Stages in the agreed order. Update the status when a stage is merged.

| Stage | Scope | Status |
|---|---|---|
| 1 | Solution, Minimal API, validated options, logging, health checks, Compose, CI | done |
| 2 | Ingestion: per-provider endpoints, HMAC with two active secrets, timestamp window, dedup, webhook and outbox in one transaction, time-partitioned deliveries table | done |
| 3 | Publishing and delivery: outbox publisher → Kafka → dispatcher, typed `HttpClient` with the standard resilience handler, scheduled retries with backoff in PostgreSQL, dead-letter, statuses; images in GHCR; first deploy to the VPS | next |
| 4 | Admin API secured by Microsoft Entra ID (bearer tokens, app roles `admin` and `viewer`): tenants, providers, secret rotation, deliveries, replay | planned |
| 5 | Redis: tenant config and secret cache with invalidation from the admin API, `SET NX EX` pre-check, distributed rate limiting | planned |
| 6 | Observability: OpenTelemetry traces across Kafka, metrics, `grafana/otel-lgtm` | planned |
| 7 | Performance: BenchmarkDotNet and k6, numbers and hardware in the README | planned |
| 8 | Optional: ClickHouse reading Kafka through the Kafka table engine, Grafana dashboard | optional |
| 9 | Optional: k3s, Helm chart and Argo CD on the VPS | optional |
