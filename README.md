# HookGate

A webhook ingestion gateway on .NET 10. It accepts signed webhooks from several providers for several tenants, verifies and deduplicates them, stores each one durably in PostgreSQL, publishes it to Kafka and delivers it to subscribers with retries and a dead-letter queue.

The point of the project is the hard parts of ingestion done properly: a success response only after a durable commit, signature checks that don't leak timing, deduplication that survives retries and replica races, delivery semantics stated honestly, and performance claims backed by measurements.

> **Status:** in progress. Ingestion, publishing to Kafka, delivery to subscribers with retries and dead letters, rate limiting, and a deploy pipeline with automatic rollback work today, tested against real PostgreSQL and Kafka (stages 1 to 3c). Still to come: a live deployment (3d), the admin API (4), Redis (5), observability (6) and measured performance numbers (7). Sections marked *planned* describe the agreed design, not code that exists yet. See [Roadmap](#roadmap).

## Architecture

```mermaid
flowchart TB
    subgraph ingest ["1 · Ingestion — HookGate.Api"]
        direction LR
        P[Webhook providers<br/>GitHub, Stripe] -->|signed POST| C[Caddy<br/>HTTPS]
        C --> RL[Rate limit<br/>in flight, per client]
        RL --> V[Verify<br/>timestamp window,<br/>HMAC over raw body]
        V --> TX[One transaction:<br/>dedup key + webhook<br/>+ outbox row,<br/>then 202]
        TX --> PG1[(PostgreSQL<br/>webhook_keys<br/>webhooks<br/>outbox)]
    end

    subgraph publish ["2 · Publishing — HookGate.Worker"]
        direction LR
        PUB[Outbox publisher<br/>NOTIFY wake-up, claim with<br/>SKIP LOCKED + lease;<br/>marks rows published<br/>only after the ack] -->|produce, acks=all| K[(Kafka<br/>topic webhooks)]
    end

    subgraph deliver ["3 · Delivery — HookGate.Worker"]
        direction LR
        FAN[Fan-out consumer<br/>one delivery per<br/>subscription] -->|then commit<br/>the offset| PG2[(PostgreSQL<br/>deliveries<br/>attempts)]
        PG2 -->|claim due| EX[Delivery executor<br/>lease, Polly<br/>within an attempt]
        EX -->|signed POST,<br/>public HTTPS only| S[Subscribers]
        EX -.->|retry or dead| PG2
    end

    ingest ==>|outbox row| publish ==>|event| deliver

    subgraph planned ["Planned"]
        direction LR
        ADM[Admin API<br/>Entra ID<br/>stage 4]
        R[Redis<br/>cache, dedup pre-check<br/>stage 5]
        OT[OpenTelemetry<br/>+ Grafana<br/>stage 6]
    end

    deliver ~~~ planned

    classDef todo stroke-dasharray: 5 5,color:#777
    class ADM,R,OT todo
```

**Ingestion** (`HookGate.Api`): in production, Caddy terminates HTTPS and forwards only `/webhooks/*`. `POST /webhooks/{provider}/{tenant}` first passes the [rate limit](#rate-limiting), then reads the raw body with a size limit, checks the signature headers and the timestamp window, resolves the tenant's secrets, verifies the HMAC, and writes the deduplication key, the webhook and an outbox row in one PostgreSQL transaction. A delivery id that is already stored makes the request a duplicate, and nothing is written again. Only after the commit does it answer `202`. The exact contract is in [Ingestion contract](#ingestion-contract).

**Publishing** (`HookGate.Worker`): the outbox publisher wakes on `NOTIFY` (with a slow poll as a safety net), claims due rows with `FOR UPDATE SKIP LOCKED` and a lease so several replicas can run side by side, produces them to Kafka outside any transaction and marks a row published only after the broker has acknowledged it. See [Where a crash may land](#where-a-crash-may-land) and [Published events](#published-events).

**Delivery** (`HookGate.Worker`): the dispatcher has two parts. The fan-out consumer reads events from Kafka, inserts one delivery row per active subscription of the tenant and provider, and commits the offset once those rows are committed. The delivery executor works from PostgreSQL: it claims the deliveries that are due, first attempts and retries alike, and POSTs each to its subscriber endpoint through an `HttpClient` from `IHttpClientFactory` with a resilience pipeline. Requests are signed with the subscription's secret and sent only to public addresses. It records every attempt, schedules a retry on a backoff schedule, and marks a delivery that keeps failing as dead, from where an operator will replay it through the admin API of stage 4. See [Subscribers and fan-out](#subscribers-and-fan-out), [Every attempt runs from PostgreSQL](#every-attempt-runs-from-postgresql), [Outgoing requests: signed and confined to public addresses](#outgoing-requests-signed-and-confined-to-public-addresses), [Dead letters are a status, not a table](#dead-letters-are-a-status-not-a-table) and [Delivered requests](#delivered-requests).

**Administration** (`HookGate.Api`, *planned*): a REST API for tenants, providers, secret rotation, delivery history and replay. It accepts bearer tokens issued by Microsoft Entra ID and authorizes by app role.

### Modules

| Project | Responsibility | Status |
|---|---|---|
| `src/HookGate.Api` | HTTP host: ingestion, health checks; admin API from stage 4 | in use |
| `src/HookGate.Core` | Models, HMAC verification, timestamp window, provider definitions, outgoing signatures, the retry schedule and the public-address check. No ASP.NET or infrastructure dependencies, so the hot path can be unit-tested and benchmarked in isolation | in use |
| `src/HookGate.Hosting` | What both hosts share: the PostgreSQL data source and its options, the health endpoints | in use |
| `src/HookGate.Infrastructure` | EF Core and migrations, the ingest transaction, partitions and retention, the outbox publisher, the Kafka producer and consumer, fan-out, the delivery executor and its `HttpClient`; Redis from stage 5 | in use |
| `src/HookGate.Worker` | Background services: outbox publisher, fan-out consumer, delivery executor, partition and retention maintenance | in use |
| `tests/HookGate.UnitTests` | Pure unit tests | in use |
| `tests/HookGate.IntegrationTests` | The real API and Worker in memory against real PostgreSQL and Kafka (later Redis) in Testcontainers, and a real HTTPS subscriber | in use |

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

### Where a crash may land

At-least-once holds only if each step records its progress after the work it stands for is durable, never before. Three places decide this: the publisher, the fan-out consumer and the delivery executor.

The publisher marks an outbox row published only after the broker has acknowledged the message. It works like the delivery executor described below, with a lease instead of a long transaction:

1. One statement claims the rows that are due, oldest first, with `FOR UPDATE SKIP LOCKED`, up to `Outbox:BatchSize` rows and `Outbox:MaxBatchBytes` of bodies as `jsonb` prints them. It gives them a lease by moving their due time past `Kafka:MessageTimeout` plus a minute and stamping them with a claim token. No other publisher takes them until the lease runs out.
2. It reads their webhooks and produces them with `acks=all` and idempotence enabled, outside any transaction, and waits for every acknowledgement.
3. One transaction records the outcomes, each only if the row still carries the claim token: acknowledged rows are marked published, others get their next due time.

A crash after the acknowledgement and before step 3 publishes the row again when its lease has run out; marking first and crashing before the acknowledgement would lose it. Once events are handed to the producer, shutdown doesn't cut the wait short: the Worker's shutdown timeout and `stop_grace_period` in Compose leave room for the answer and the record, so a deploy doesn't publish its last batch twice. The Worker's services stop side by side, so the timeout covers the longest of their waits, not their sum: the publisher's for the broker and the executor's for requests already sent.

An outbox row is due from the time the API received its webhook, and the publisher compares that with its own clock. The hosts keep their clocks in sync over NTP; an API clock ahead of the Worker's would only delay a row to the next poll, by up to `Outbox:PollInterval`.

A row the broker didn't acknowledge is due again after a backoff, 1 s doubling up to 5 min, and doesn't hold back the rows behind it. A row the broker will never take, such as one over the message limit, or whose webhook is gone, is parked: it keeps `parked_at` and `last_error` and is never claimed again. A failed row can be overtaken by later ones, so events are not ordered, which webhook providers don't promise either.

An idempotent producer that hits a fatal error refuses every later message. The Worker then reports itself not ready, stops with exit code 1 and relies on being restarted, which `restart: unless-stopped` does in Compose.

With one broker, an acknowledgement means the event is in the broker's page cache, not yet on disk: `acks=all` has one replica to wait for, and Kafka leaves flushing to the operating system. A power loss right after the acknowledgement can lose an event whose row is already marked published. The row and its webhook stay in PostgreSQL, so the event can be published again. A second broker, not `fsync` on every message, is the usual cure, and stage 3d's single VPS doesn't have one.

The fan-out consumer commits a Kafka offset only after the delivery rows for that event are committed in PostgreSQL. Auto-commit of offsets is off. A crash between the two makes Kafka hand the message over again, and the insert with `ON CONFLICT DO NOTHING` then adds nothing. Committing the offset first would drop the event whenever the Worker dies before the rows exist. A batch keeps only the position and the header of each message, never its body, so its memory depends on `FanOut:BatchSize` alone. When the insert fails, the consumer seeks back to the first message of the batch and tries again after a backoff of 1 s doubling up to 30 s, so a PostgreSQL outage stalls fan-out instead of skipping events. A partition that a rebalance took away in the meantime is left to its new owner, which reads it again from the last committed offset. A `traceparent` header that is not a valid W3C trace context is dropped rather than allowed to fail the insert. A message that is not an event envelope can't become readable by waiting, since only the Worker writes the topic: it is logged with its partition and offset and committed.

The delivery executor never holds a transaction across an HTTP call. It claims a delivery in a short transaction by setting a lease on the row, sends the request, and then writes the attempt and the new state (delivered, retry scheduled, or dead-lettered) in a second transaction that also releases the lease. That write applies only if the lease is still the executor's own. If the executor dies mid-attempt, the lease runs out and another replica takes the delivery; if it died after the subscriber's `200`, the request goes out a second time, which is the duplicate the subscriber deduplicates by event id. The lease is `Delivery:RequestTimeout` plus 30 s, longer than the total timeout of one attempt, so an attempt that is still running is never taken over.

Each order is tested by stopping the step in between. For the publisher: an event the broker doesn't acknowledge is retried after its backoff while the rest of its batch is marked, failing rows don't hold back the rows behind them, an event larger than a real topic accepts is parked, a second publisher skips leased rows and takes them over once the lease has run out, the late first publisher's outcome is then ignored, and a pass stopped after handing events over still records their outcome. For the consumer: a failed insert leaves the offset uncommitted and the batch is consumed again, and a message consumed twice adds no second delivery. For the executor: a delivery whose lease has run out is taken over by another executor, and the outcome the first one records late is ignored.

The publisher wakes on a `NOTIFY` that a statement trigger on the outbox sends when an ingest transaction commits, and polls every `Outbox:PollInterval` in case a notification is lost, for example while its listening connection is being reopened. `NOTIFY` is not free: PostgreSQL serialises the commits of transactions that notified on a global lock. The ingest path pays this on every webhook; stage 7 measures it, and the poll alone is the fallback if it shows.

### Why Redis when there is a unique index

The unique index on `(tenant_id, provider, delivery_id)` is the source of truth for deduplication: it is transactional and survives restarts. It sits on a table of its own, for the reason given in [Storage layout](#storage-layout). Redis sits in front of it as a cheap filter, so a burst of provider retries is answered without opening a database transaction. Redis alone would not be enough: keys expire, can be evicted, and can be lost on failover. If Redis is unavailable, requests fall through to the index and the outcome is the same, only slower. Redis also caches tenant secrets (invalidated by the admin API) and backs a rate limiter shared by all API replicas.

*Planned* for stage 5. The order of the Redis write and the commit matters, because a hit is answered `200` without asking PostgreSQL. The obvious form, `SET NX EX` before the transaction, loses webhooks: if the transaction then fails, the key is already there, the provider's retry is taken for a duplicate, and the webhook is never stored. So the request only reads the key before the transaction and writes it after the commit:

1. `GET` the key. A hit means some request has committed this delivery; answer `200`.
2. On a miss or a Redis error, run the transaction. The index decides, as it does without Redis.
3. After the commit, and also when the index reports a duplicate, `SET` the key with an expiry. A failure here is logged and ignored: the next retry takes the slower path.

A key therefore exists only for a delivery that is committed. Its expiry is shorter than the retention of the deduplication keys in PostgreSQL, so Redis never remembers a delivery the index has forgotten. One case is left to the operator: restoring PostgreSQL to an earlier point in time leaves keys for webhooks that no longer exist, so the Redis keys are flushed as part of a restore. A test fails the transaction after a miss and checks that the retry is stored and answered `202`.

### Why Kafka

Kafka keeps events after they are consumed, so a dispatcher bug can be fixed and events replayed from an offset. Consumer groups spread fan-out across Worker replicas. In phase 2, ClickHouse reads the same topic through its Kafka table engine for delivery analytics without any extra .NET code. RabbitMQ would also fit a pure task queue, and per-message retries are simpler there; here replay and the second consumer weighed more. The client is `Confluent.Kafka` without an abstraction layer, so producer settings such as idempotence and `acks=all` stay visible.

Kafka carries events from the outbox to fan-out and keeps them for replay and other consumers. The message carries the whole webhook, not a reference to its row, so a replay from Kafka and the ClickHouse feed don't depend on what PostgreSQL still keeps; its format is in [Published events](#published-events). It is not the queue for delivery attempts; that is PostgreSQL, for the reasons in [Every attempt runs from PostgreSQL](#every-attempt-runs-from-postgresql).

### Two retry layers, on purpose

Delivery to a subscriber is retried at two levels with different jobs. Inside one attempt, the standard resilience handler from `Microsoft.Extensions.Http.Resilience` (Polly) covers blips: a per-try timeout, a few retries with jitter over seconds, and a circuit breaker so a dead subscriber isn't hammered. Its total timeout stays well below the lease an executor holds on a delivery, so a slow subscriber can't make two replicas attempt the same delivery at once. If the attempt still fails, the next try is scheduled in PostgreSQL with backoff over minutes to hours, and after the last one the delivery is marked dead. That state survives Worker restarts and deploys, which in-memory retries can't. Keeping the layers separate avoids multiplied retries: nothing else on the path retries.

With the defaults one attempt tries for at most `Delivery:RequestTimeout` (30 s): up to `Delivery:InnerRetries` (2) more tries of at most `Delivery:AttemptTimeout` (10 s) each, after a network error, `408`, `429` (honouring `Retry-After`) or `5xx`. A refused address is not retried. The circuit breaker is kept per subscriber host, so one dead endpoint doesn't open the breaker for others; while it is open, an attempt fails at once and counts like any other. Across attempts the schedule is `Delivery:RetryDelays` with `Delivery:RetryJitter`: 5 s, 5 min, 30 min, 2 h, 5 h, 10 h and 10 h, each ±20%, so eight attempts over about 27 hours.

Polly also retries `POST`. That is acceptable here because delivery is at-least-once anyway and every request carries the event id for the subscriber to deduplicate on.

### Subscribers and fan-out

A subscription is an endpoint that receives a tenant's webhooks from one provider: a URL, a signing secret and an active flag, keyed by tenant and provider. A tenant can have several for the same provider. There is no filter by event type; a subscriber gets everything the provider sends for that tenant.

Fan-out happens in the dispatcher, not at ingestion, so the request path stays one transaction of fixed size whatever the number of subscribers. For each consumed event the fan-out consumer reads the active subscriptions and inserts one delivery row per subscription, due immediately, with `ON CONFLICT DO NOTHING` on the event and subscription. That insert is what makes a redelivered Kafka message harmless. From there each delivery has its own status, attempt count and next attempt time, so one dead endpoint doesn't hold back the others.

The set of subscribers is fixed when the event is first dispatched. A subscription added later doesn't receive older events, and one that is deactivated stops receiving attempts, including retries already scheduled. An event with no active subscription leaves no trace on the delivery side: no row is written and its offset is committed. Its webhook and outbox row are still in PostgreSQL.

Any `2xx` is success. Everything else is a failed attempt: other status codes, redirects, timeouts and connection errors. Only the status code and the duration are recorded; the response body is not read.

Until the admin API arrives in stage 4, subscriptions are inserted with SQL, like tenant secrets.

### Dead letters are a status, not a table

A delivery that has used up its retries keeps its row and gets the status `dead`. Moving it to a table of its own was the alternative. That would keep the working table smaller and let dead letters have a retention of their own, but it turns two state changes into moves between tables: dead-lettering becomes a `DELETE` plus an `INSERT` that must still check the lease, replay becomes the move back, and the admin API has to look in two places for a delivery's state. With a status, both are one `UPDATE`, the attempts stay attached to one id, and the cost is a partial index for the executor's claim (`WHERE status = 'pending'`; a scheduled retry is a pending row that isn't due yet) and another for the list of dead letters. Dead letters are dropped with their monthly partition, which gives an operator the whole retention period to replay them.

### Every attempt runs from PostgreSQL

A failed attempt leaves a delivery row with the time of the next one. Something has to pick it up when that time comes, and the same component can just as well make the first attempt. So the Kafka consumer only fans out, and one executor makes every attempt from the delivery rows: it claims the rows that are due with `FOR UPDATE SKIP LOCKED` and a lease, so replicas share the work, and sends up to `Delivery:MaxConcurrency` requests at a time. It wakes on `NOTIFY` when new deliveries are inserted, and otherwise sleeps until the next retry is due, at most `Delivery:PollInterval`.

One subscriber with a backlog must not take every slot. The claim counts the leases each subscription already holds, across replicas, and keeps no more than `Delivery:PerSubscriptionConcurrency` in flight for one subscription; the rest wait for a later claim while other subscriptions go on. Each subscription below its limit offers its oldest due rows through an index on subscription and due time, and the oldest of those are claimed. A subscription with a million due rows therefore costs the claim one index probe, not a walk past its backlog; the price is one probe per subscription on every claim, which stage 7 measures. Counting across replicas needs one claim at a time, so the claim takes a transaction-level advisory lock for its one statement.

What this buys:

- One delivery path. A first attempt and a tenth go through the same code, the same signing and the same checks.
- No HTTP call inside the Kafka poll loop. With several subscribers per event, attempts made by the consumer would add up towards `max.poll.interval.ms`, and one slow subscriber would hold back every event behind it in the partition.
- Retries don't need Kafka to be up, and the delivery state has one home.

What it costs:

- PostgreSQL is the work queue for every delivery, so each attempt pays one more write, for the claim. Stage 7 measures it.
- A first attempt starts when the executor wakes, not when the message is consumed.
- Kafka does less on the delivery side than the diagram suggests: it is transport, a replayable log and the feed for other consumers, not the delivery queue.

The alternatives were considered. Letting the consumer make the first attempt and a poller the retries keeps Kafka busier, but leaves two delivery paths and the HTTP call in the poll loop. Publishing due retries back to a Kafka topic gives one executor, but adds a second outbox with its own duplicate window and makes retries depend on the broker. Delay topics in Kafka alone would move retry state out of PostgreSQL, where the admin API needs it for statuses and replay.

The trace context that arrives in the Kafka message is stored on the delivery row, so every attempt continues the trace of the webhook it belongs to.

### Outgoing requests: signed and confined to public addresses

**Signature.** A subscriber has to be able to tell that a request comes from the gateway, and the provider's own signature can't serve: the stored body is not byte-identical to what the provider signed (see [Storage layout](#storage-layout)). Each request is signed with the subscription's secret following the [Standard Webhooks](https://www.standardwebhooks.com/) specification: the headers `webhook-id` (the stable event id), `webhook-timestamp` (the time of this attempt) and `webhook-signature` (`v1,` and the base64 HMAC-SHA256 of `<id>.<timestamp>.<body>`). The id and the timestamp are inside the signed content, so a captured request can't be replayed under a new id and stops verifying once the subscriber's tolerance window has passed. Every retry is signed again with its own timestamp. During a rotation the header carries one signature per active secret, at most two, the same rule the gateway applies to incoming webhooks. A published format means a subscriber can verify with an existing library instead of code written for this gateway.

**SSRF.** Subscriber URLs are data that the gateway fetches from inside its own network, next to PostgreSQL, Kafka, Redis and the cloud metadata endpoint. Without a check, a subscription pointing at `http://169.254.169.254/` or `http://postgres:5432/` turns the Worker into a proxy into that network. The checks:

- Only `https` URLs without credentials in them are accepted.
- The address is checked when the connection is made, not when the subscription is saved. The handler's connect callback resolves the host, refuses every address that is not public (loopback, private, link-local, carrier-grade NAT, unique-local and IPv4-mapped IPv6, multicast, unspecified), and connects to the address it has just checked. Checking the URL at registration alone would not hold: the name can resolve to a public address then and to a private one at delivery time.
- Redirects are not followed. A `3xx` is a failed attempt, so a public endpoint can't forward the request inwards.
- No proxy from the environment is used, and the response body is not read.

`Delivery:AllowPrivateNetworks` turns the address check off so that tests and local runs can deliver to a server on the same machine. It defaults to `false` and is never set in `deploy/`.

### Rate limiting

Verification has to look up the tenant's secrets, so every request, signed or not, costs a PostgreSQL query. Without a limit, anyone who finds the URL can spend the connection pool.

The API uses the rate limiter that ships with ASP.NET Core, in process, with two limits chained on the ingestion endpoints and applied before the body is read or the database is touched:

- a limit on ingestion requests in flight for all callers together (`RateLimit:ConcurrentRequests`, with `RateLimit:QueueLimit` waiting), against a flood from many addresses, which a limit per address can't see. It bounds the work in flight, not connections: the pool's `Maximum Pool Size` does that, and requests beyond it wait for a connection;
- a token bucket per client address (`RateLimit:PermitsPerSecond`, `RateLimit:Burst`), against one caller sending too much. An IPv4 address is one client; IPv6 clients are counted by their /64 prefix, since one host usually holds a whole /64.

The concurrency limit comes first on purpose: a token taken from the bucket is not given back when a later limiter refuses, so in the other order a request queued for a slot would pay twice. A request over either limit gets `429` with `Retry-After` and a problem document, or no body if it accepts no JSON; health endpoints are never limited.

Behind Caddy the client address comes from `X-Forwarded-For`, which is believed only from the networks in `ForwardedHeaders:KnownNetworks`, the proxy's, and only its last hop; otherwise every caller would share Caddy's bucket, and anyone could pick their own by sending the header. Without known networks, as in tests and the local stack, forwarding is off and the address of the connection counts. ASP.NET Core believes every caller when both of its trust lists are empty, so the API turns the middleware off rather than leaving them empty.

A slow body holds its slot in the concurrency limit while it arrives. Kestrel's minimum request body rate (240 bytes/s after a 5 s grace) closes such connections, so one slow client can't hold slots for long; a limit on connections per address is left for stage 5.

The limit is a guard against floods, not traffic shaping, and it is set well above any provider's real rate: providers send for all their tenants from a few addresses, and not every provider retries a rejected delivery, so a `429` to legitimate traffic can lose a webhook. The limiter counts per replica. Stage 5 replaces it with the Redis-backed limiter shared by all replicas and adds the secret cache, which removes the query for repeated lookups.

### Admin authentication with Microsoft Entra ID

The admin API is a pure OAuth 2.0 resource server: `AddJwtBearer` with the Entra ID authority and audience, signing keys fetched through OIDC discovery, and authorization policies on the app roles `admin` (changes) and `viewer` (read-only). There is no login endpoint, no token issuing and no identity container to run, so the gateway holds no passwords or signing keys. Integration tests sign tokens with a test key by overriding the JwtBearer options, so neither tests nor CI need Entra ID; for local runs `dotnet user-jwts` issues development tokens with the same roles.

### Storage layout

The `webhooks` table is partitioned by month, so that old data can be removed by dropping whole partitions, which is instant and leaves no bloat for `VACUUM`, unlike large `DELETE`s. The outgoing `deliveries` and `delivery_attempts` are partitioned by month too, on the receive time of their event, so a webhook, its deliveries and their attempts age together and leave together. Partitions whose whole month is older than `Retention:Webhooks` are dropped by the Worker. Dropping a partition locks its parent table, so each drop gives up after two seconds of waiting, like creation, and ingestion can pause for that long once a month; the retention must be longer than the retry schedule, or a retry could come due after its webhook is gone, and the Worker refuses to start otherwise.

The API creates the `webhooks` partitions for the current and the next month in the background, at startup and every six hours; the Worker does the same for the two delivery tables, every `Retention:Interval`, and runs the retention in the same pass. One replica at a time runs the retention, under an advisory lock. A default partition catches a row whose month doesn't exist yet, so a late partition never rejects a webhook. When the month is created, its rows are moved out of the default partition in the same transaction. That transaction locks the table against inserts while it runs, and gives up when it has waited two seconds for either of its two locks. So behind a long transaction that holds the default partition (a dump, for example) the partition is delayed and ingestion pauses for a few seconds per attempt, up to two for each lock, instead of queueing behind that transaction for as long as it runs; the next attempt follows a minute later. Moving the rows is not covered by the timeout: it takes as long as the default partition is large, which is why creation runs a month ahead and that partition stays near empty.

Partitioning rules out the obvious place for the deduplication index. PostgreSQL requires a unique index on a partitioned table to include the partition key, and with the receive time in the index a retry that arrives later would never collide with the original. So the key `(tenant_id, provider, delivery_id)` lives in a small table, `webhook_keys`, that is not partitioned. Ingestion inserts the key with `ON CONFLICT DO NOTHING` in the same transaction as the webhook and the outbox row. No inserted row means a duplicate, and when two replicas receive the same delivery at once the index decides, not a check made before the insert.

Keys are kept for `Retention:DeduplicationKeys`, a window longer than any provider's retry schedule, then deleted in batches of `Retention:BatchSize`. The rows are narrow, so this is the one place where `DELETE` costs less than a second partitioning scheme. A redelivery that arrives after the window is stored as a new webhook. Published outbox rows are deleted the same way after `Retention:PublishedOutbox`, and rows never published once their webhook has gone.

Webhook bodies are stored as `jsonb`, with a GIN index only where the admin API searches inside them. That keeps a body queryable but not byte-identical: PostgreSQL normalizes whitespace and key order, so the provider's signature can't be checked again against the stored body and is not passed on to subscribers. A verified body that PostgreSQL can't store as `jsonb`, such as one with a `\u0000` escape or a number beyond the range of `numeric`, is answered `400`, and nothing of it is kept. So is a body with a number whose exponent is beyond ±32: `jsonb` keeps numbers as `numeric` and prints them in full, so the 10 bytes `[1e131000]` would come back as 131,003 characters, and a body of a few dozen kilobytes could print as more than a gigabyte. Real webhooks don't write numbers like that. With the bound, a body prints at most about seven times larger than it arrived (`1e32,` becomes 35 bytes), and the ingest statement measures what it prints: a body whose `jsonb` text wouldn't fit in a published event, 16 MiB less 64 KiB for the envelope, is answered `400` too, rather than accepted and then never published. The measurement prints each body once more inside the transaction; stage 7 will show what that costs.

An outbox row points at its webhook by id and receive time instead of copying the body. It keeps the W3C `traceparent` of the request that delivered it, the size of the body as `jsonb` prints it, for the publisher's byte budget, and the publisher's state: when it is due, its claim token, attempts, and when and why it was parked.

A delivery row is one event for one subscription: its status (`pending`, `delivered`, `dead` or `cancelled`), attempt count, next due time, claim token, last status code and error, and the `traceparent` from the Kafka message. A unique key on the event and the subscription makes fan-out idempotent. Every attempt adds a row to `delivery_attempts` with its start, duration, status code and error. `subscriptions` and `subscription_secrets` are small and not partitioned; a secret has an optional expiry, and the two newest unexpired ones sign.

Stage 2 called the incoming table `deliveries`. The name now belongs to the outgoing deliveries, one row per event and subscriber, and a migration renamed the incoming tables to `webhooks` and `webhook_keys`, together with the monthly partitions and their indexes that already existed. `delivery_id` keeps its name: it is the provider's own term for the id of a webhook.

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

Or run PostgreSQL and Kafka in Docker and the API and the Worker from the SDK, each in its own terminal:

```bash
docker compose up --detach --wait postgres kafka
```

```bash
dotnet run --project src/HookGate.Api
```

```bash
dotnet run --project src/HookGate.Worker
```

The API listens on `http://localhost:8080`, the Worker's health endpoints on `http://localhost:8081`. Kafka is reachable from the host at `localhost:9094` and from containers at `kafka:9092`.

Stop and remove the stack with its data:

```bash
docker compose down --volumes
```

### Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /health/live` | The process is up. Checks no dependencies, so a database outage doesn't get healthy instances restarted. |
| `GET /health/ready` | Dependencies are reachable: PostgreSQL for the API; PostgreSQL, Kafka and the topic for the Worker. Returns `503` when they are not, so traffic is routed elsewhere. |
| `POST /webhooks/{provider}/{tenant}` | API only. Accepts a signed webhook. See [Ingestion contract](#ingestion-contract). |

The API and the Worker both serve the two health endpoints; the Worker serves nothing else.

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
| `400` | The signature is valid, but the body is not JSON, can't be stored as `jsonb`, has a number with an exponent beyond ±32, or has no usable delivery id (1 to 128 visible ASCII characters). |
| `401` | Verification failed. The response is the same for every cause. |
| `404` | Unknown provider. |
| `413` | The body is larger than `Ingestion:MaxBodyBytes`. Checked before the signature, by the declared length and again while reading, so an unsigned caller can make the gateway buffer the limit at most. |
| `429` | Over the rate limit for the client's address, or too many ingestion requests in flight. `Retry-After` says when to try again; see [Rate limiting](#rate-limiting). Checked before anything else. |

To send a webhook to the local stack, add a secret for a tenant and sign a body with it:

```bash
docker compose exec postgres psql -U hookgate -c "INSERT INTO tenant_secrets (tenant_id, provider, secret, created_at) VALUES ('acme', 'github', 'local-test-secret', now())"
```

```bash
BODY='{"action":"opened"}'; curl -i http://localhost:8080/webhooks/github/acme -H "Content-Type: application/json" -H "X-GitHub-Delivery: $(uuidgen)" -H "X-Hub-Signature-256: sha256=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac local-test-secret -r | cut -d' ' -f1)" -d "$BODY"
```

The first call answers `202`; the same delivery id sent again answers `200`. To see the event the Worker published:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic webhooks --from-beginning --formatter-property print.key=true --formatter-property print.headers=true
```

### Published events

The Worker publishes every stored webhook to the topic `Kafka:Topic` (`webhooks`). It creates the topic at startup if it is missing, with `Kafka:TopicPartitions` partitions, `Kafka:TopicRetention` retention and a 16 MiB message limit, and leaves an existing topic as it is. Brokers in `compose.yaml` don't create topics on their own.

| Part | Content |
|---|---|
| Key | The event id, a UUID. Events are spread over partitions by it; no order is promised, as webhook providers promise none. |
| Header `traceparent` | The W3C trace context of the ingest request, when there was one. |
| Value | JSON, UTF-8: `{"id", "tenantId", "provider", "deliveryId", "receivedAt", "body"}`. `body` is the webhook as JSON, not a string. |

The body is the one stored in PostgreSQL, so it is not byte-identical to what the provider sent (see [Storage layout](#storage-layout)). Ingestion refuses a body that would make the event larger than 16 MiB, so an event is parked for its size only when the topic accepts less. The Worker warns at startup when an existing topic accepts less, and its Kafka clients never let a broker create the topic on their behalf with the broker's defaults. The producer uses `acks=all` with idempotence and LZ4 compression. Delivery is at-least-once: consumers deduplicate on `id`.

### Delivered requests

Each delivery is a `POST` to the subscription's URL with the same JSON envelope as the Kafka message (see [Published events](#published-events)) and these headers:

| Header | Content |
|---|---|
| `Content-Type` | `application/json` |
| `webhook-id` | The event id. It is the same on every attempt and for every subscription; deduplicate on it. |
| `webhook-timestamp` | Unix seconds of this attempt. |
| `webhook-signature` | `v1,` and the base64 HMAC-SHA256 of `<webhook-id>.<webhook-timestamp>.<body>`, one per active secret, separated by spaces. |

A subscription secret has the Standard Webhooks form `whsec_` and the base64 of the key, 24 to 64 bytes; 32 random bytes is the usual choice. Up to two unexpired secrets sign, the newest first. A delivery whose subscription has no usable secret is not sent: the attempt is recorded as failed and retried on the schedule, so a secret added in time still saves it.

The trace context is kept on the delivery row but not sent: a subscriber is outside the gateway's trace, and a `traceparent` from the gateway would tie their traces to ours.

### Configuration

Settings come from `appsettings.json`, environment variables (use `__` as the separator, e.g. `Ingestion__MaxBodyBytes`) and, in Development, user secrets. All options are validated at startup: an invalid value stops the process with a message naming the setting.

| Setting | Default | Allowed | Meaning |
|---|---|---|---|
| `ConnectionStrings:Postgres` | none | required | PostgreSQL connection string |
| `Database:MigrateOnStartup` | `false` | `true`, `false` | Apply pending EF Core migrations before the API starts serving. On in Development and in `compose.yaml` |
| `Ingestion:SignatureTolerance` | `00:05:00` | 30 s to 1 h | How far a signed timestamp may differ from server time |
| `Ingestion:MaxBodyBytes` | `262144` | 1 KiB to 10 MiB | Largest accepted webhook body |
| `RateLimit:PermitsPerSecond` | `50` | 1 to 100000 | Ingestion requests per second per client address (an IPv6 /64), added once a second |
| `RateLimit:Burst` | `200` | 1 to 1000000, at least `PermitsPerSecond` | Requests one client address may send at once before the rate applies |
| `RateLimit:ConcurrentRequests` | `64` | 1 to 10000 | Ingestion requests in flight for all clients together |
| `RateLimit:QueueLimit` | `128` | 0 to 10000 | Requests waiting for a free slot before `429` |
| `ForwardedHeaders:KnownNetworks` | none | up to 16 networks in CIDR notation | Networks of the reverse proxy, whose `X-Forwarded-For` names the client. As an array: `ForwardedHeaders__KnownNetworks__0=172.30.0.0/24` |
| `Kafka:BootstrapServers` | none | required by the Worker | Kafka brokers, `host:port` separated by commas |
| `Kafka:Topic` | `webhooks` | Kafka topic name | Topic the outbox is published to |
| `Kafka:TopicPartitions` | `3` | 1 to 1000 | Partitions of a topic the Worker creates |
| `Kafka:ReplicationFactor` | `1` | 1 to 5 | Replicas of a topic the Worker creates; one broker, so one |
| `Kafka:TopicRetention` | `7.00:00:00` | 1 h to 365 days | How long Kafka keeps events, which bounds replay from an offset |
| `Kafka:MessageTimeout` | `00:00:30` | 5 s to 5 min | How long the producer tries before an event counts as not acknowledged. Claimed outbox rows are leased for this plus a minute, and the Worker's shutdown timeout is this plus 15 s; raise `stop_grace_period` in Compose with it |
| `Outbox:BatchSize` | `100` | 1 to 1000 | Outbox rows claimed per pass |
| `Outbox:MaxBatchBytes` | `8388608` | 64 KiB to 256 MiB | Bodies claimed per pass, measured as `jsonb` prints them; the first due row is taken whatever its size. The Worker holds them as .NET strings and builds each envelope, so a pass takes about two to three times this in memory |
| `Outbox:PollInterval` | `00:00:10` | 1 s to 5 min | How often the publisher looks for rows when no `NOTIFY` arrives |
| `Kafka:ConsumerGroup` | `hookgate-fanout` | Kafka group id | Consumer group of the fan-out consumer; replicas in one group share the partitions |
| `FanOut:BatchSize` | `100` | 1 to 1000 | Messages fanned out in one insert and one offset commit |
| `FanOut:BatchWait` | `00:00:00.100` | 0 to 5 s | How long the consumer waits to fill a batch after its first message |
| `Delivery:MaxConcurrency` | `32` | 1 to 1000 | Requests to subscribers in flight per Worker |
| `Delivery:PerSubscriptionConcurrency` | `4` | 1 to 100 | Requests in flight to one subscription, across all Workers |
| `Delivery:PollInterval` | `00:00:05` | 1 s to 5 min | Longest sleep of the executor when no `NOTIFY` arrives |
| `Delivery:AttemptTimeout` | `00:00:10` | 1 s to 1 min | Timeout of one HTTP try, and of connecting |
| `Delivery:RequestTimeout` | `00:00:30` | 2 s to 5 min, above `AttemptTimeout` | Total time of one attempt with its inner retries. Deliveries are leased for this plus 30 s, and the Worker's shutdown timeout is at least this plus 15 s |
| `Delivery:InnerRetries` | `2` | 0 to 5 | Tries after the first within one attempt |
| `Delivery:RetryDelays` | 5 s, 5 min, 30 min, 2 h, 5 h, 10 h, 10 h | 1 to 20 delays, each 1 s to 1 day | Delay before each next attempt; one more attempt than delays. As an array: `Delivery__RetryDelays__0=00:00:05`, … |
| `Delivery:RetryJitter` | `0.2` | 0 to 0.5 | Each delay is spread by up to this fraction either way |
| `Delivery:AllowPrivateNetworks` | `false` | `true`, `false` | Deliver to private and loopback addresses. Tests and local runs only; on in Development |
| `Retention:Webhooks` | `90.00:00:00` | 7 to 3650 days, above the whole retry schedule plus a day | Age after which the months of webhooks, deliveries and attempts are dropped |
| `Retention:DeduplicationKeys` | `30.00:00:00` | 1 to 365 days | How long a delivery id is remembered |
| `Retention:PublishedOutbox` | `1.00:00:00` | 1 h to 30 days | How long a published outbox row is kept |
| `Retention:Interval` | `01:00:00` | 1 min to 1 day | How often partitions are created and retention runs |
| `Retention:BatchSize` | `1000` | 100 to 100000 | Rows per `DELETE` |

The `ConnectionStrings`, `Database`, `Ingestion`, `RateLimit` and `ForwardedHeaders` settings belong to the API (the Worker reads only the connection string); `Kafka`, `Outbox`, `FanOut`, `Delivery` and `Retention` belong to the Worker.

Logs are JSON lines on stdout outside Development and single-line text in Development.

## Testing

```bash
dotnet test
```

Unit tests need nothing. Integration tests start PostgreSQL and Kafka in Docker through Testcontainers, so Docker must be running; one container of each is shared by the whole test assembly. Tests that publish get a database and a topic of their own, because a publisher claims every pending row. Tests run on Microsoft.Testing.Platform, configured in `global.json`.

The ingestion tests send signed requests through the real API on a fake clock. They cover duplicates, concurrent copies of one delivery racing each other, secret rotation and expiry, the timestamp window at its edges, the body limit with and without `Content-Length`, and a write that fails halfway and must leave no deduplication key behind.

The publishing tests run the outbox publisher against real PostgreSQL with a real broker or a scripted one, as listed in [Where a crash may land](#where-a-crash-may-land), and run the API and the Worker side by side with a poll interval of five minutes, so that a webhook reaching Kafka within seconds proves the `NOTIFY` wake-up. A migration test upgrades a stage 2 schema with a partition and rows in it.

The delivery tests send to a real HTTPS server on loopback with a certificate made for the test; they trust that one certificate and allow private networks, and change nothing else in the Worker's handler. They cover the signature and the envelope, rotation and expiry of subscription secrets, retries on a fake clock until the delivery is dead, a redirect that is not followed, a loopback subscriber refused when private networks are not allowed, a deactivated subscription, a webhook that is gone, a lease taken over, and the limit per subscription. The fan-out tests run the consumer against a real topic, and the retention tests drop real partitions. One test runs the API and the Worker together, from the signed webhook to the subscriber's request. Polly's retries inside an attempt are off in tests on a fake clock, which would never let their delays pass.

The rate limit tests set the connection's address per request, so they can play a client behind the proxy and one that only pretends to be: a forwarded address counts only from a known network. They hold a request in flight inside the secret lookup to fill the concurrency limit.

`deploy/smoke.sh` runs the production stack on the local Docker, as described under [CI/CD](#cicd); it needs ports 80 and 443 free.

## CI/CD

- **CI** (`.github/workflows/ci.yml`) runs on every pull request and push to `main`: Release build with warnings as errors, all tests including Testcontainers, and a smoke test that brings up the Compose stack, waits for `/health/ready` of the API and the Worker, sends a signed webhook and waits until its outbox row is published, then subscribes an endpoint whose host never resolves and waits for a failed attempt with a retry scheduled.
- **AI review** (`.github/workflows/ai-review.yml`) runs on pull requests: Gemini reviews the diff against the invariants and conventions in `CLAUDE.md` and keeps one comment per pull request, updated on every push with which earlier problems were fixed. It is a second opinion, not a gate.
- **Deploy smoke** (`deploy-smoke` in `ci.yml`, every pull request): `deploy/smoke.sh` builds the images and deploys them with the production Compose file through `deploy/deploy.sh`, in the server's directory layout. It checks the stack from outside through Caddy: a signed webhook is accepted over HTTPS, health endpoints are not public, a flood from one address gets `429`. Then it deploys a release whose images never become ready and whose Caddy config answers `418` to everything, and checks that the previous release is back and serving with its own Caddy config. It runs the same on a laptop with Docker, and refuses to run where a `hookgate-prod` stack exists, since it ends by deleting that project's volumes.
- **Images**: after every check passes on a push to `main`, the `publish` job builds the `api` and `worker` images of that commit again and pushes them to `ghcr.io/<owner>/hookgate-api` and `hookgate-worker`, tagged with the full commit SHA and nothing else: no `latest`, so a deploy always names the exact build it runs. It is the commit that the checks tested, not the image bytes: the base image `aspnet:10.0-noble-chiseled` is not pinned to a digest, so a rebuild can pick up a newer patch of it.
- **Deployment** (`.github/workflows/deploy.yml`): on a `v*` tag or a manual run with a SHA, after approval in the GitHub Environment `production`. It checks that the commit is on `main` and that CI published both images for it, copies `deploy/` of that commit to `releases/<sha>/` on the server over SSH as the `deploy` user, and runs that release's `deploy.sh <sha>`. It never builds. One deploy runs at a time.

### Deployment

One VPS runs `deploy/compose.prod.yaml`: PostgreSQL, Kafka, the API, the Worker and Caddy. PostgreSQL allows 50 connections; the API's pool takes up to 30 and the Worker's up to 15, set in their connection strings. Only Caddy publishes ports, 80 and 443, with certificates from Let's Encrypt. It forwards `/webhooks/*` to the API and answers everything else with `404`; the admin API joins it at stage 4. PostgreSQL and Kafka have no published ports. The health ports of the API and the Worker listen on the server's loopback only, for `deploy.sh`. The Docker network has a fixed subnet, because the API believes `X-Forwarded-For` only from it. Logs rotate at 10 MB × 3 per container. Caddy's access log drops request and response headers, which carry signatures.

On the server everything lives under `~/hookgate`: `.env` with the secrets, `releases/<sha>/` with `deploy/` of each release (the Compose file, `caddy/Caddyfile`, `deploy.sh`), and `state/current` with the SHA that last became ready. Caddy mounts the `caddy/` directory of its release, so a new release, or a rollback, recreates it with that release's config.

`releases/<sha>/deploy.sh <sha>`:

1. takes a lock, so two deploys can't overlap;
2. pulls both images first, so a missing one leaves the running release untouched;
3. starts the stack with the images and files of `<sha>` and waits up to 120 s for `/health/ready` of the API and the Worker, and for an unsigned webhook sent through Caddy to get the API's `401`. That check skips certificate validation: it tests the route, and on the first deploy the certificate may still be on its way;
4. if all of that works, records the SHA in `state/current` and removes the images and release directories other than this one and the one before it. A failure to clean up is reported but doesn't fail the deploy;
5. if not, prints the last log lines, starts the release from `state/current` again with its own files, and exits with an error, so the workflow fails.

A rollback changes images, never the schema: migrations run when the API starts, and nothing reverts them. So every migration has to work with the release before it: add columns and tables first, and drop what the old code reads only one release later.

Secrets live in `~/hookgate/.env` on the server, mode `600`, never in the repository; `deploy/.env.example` lists them. `POSTGRES_PASSWORD` is placed into connection strings as is, so it is letters and digits only. The SSH key and the server's host key live only in the secrets of the `production` environment. SSH runs with `StrictHostKeyChecking yes` and `BatchMode yes`: a host key that isn't in the secret fails the deploy instead of being accepted. The server needs Docker with the Compose plugin, `curl` and `flock`, a `deploy` user in the `docker` group without sudo, and a firewall that allows 22, 80 and 443.

Before the first deploy (stage 3d):

- create the `production` environment with a required reviewer and the secrets `DEPLOY_HOST`, `DEPLOY_SSH_KEY` and `DEPLOY_KNOWN_HOSTS`;
- limit the environment's deployment branches and tags to `main` and `v*`. A manual run uses the workflow file of the branch it is started from, so the check that the commit is on `main` only holds if other branches can't reach the environment;
- make both GHCR packages public, so the server pulls without registry credentials;
- point the domain's DNS at the server with an A record only. The Docker network has no IPv6, so with an AAAA record Docker would hand IPv6 connections to Caddy from its gateway address, and every IPv6 client would share one bucket;
- write `~/hookgate/.env`.

### Memory on the VPS

The limits are set in `deploy/compose.prod.yaml`; the figures are estimates until the first deploy replaces them with measured ones. Everything runs on one machine, and the broker is the largest tenant of it: Kafka's default heap alone is 1 GB.

| Container | Limit | Note |
|---|---|---|
| Kafka (KRaft, one node) | 768 MB | heap capped at 512 MB |
| PostgreSQL | 512 MB | `shared_buffers` 128 MB |
| `api` | 256 MB | |
| `worker` | 256 MB | |
| Redis (stage 5) | 96 MB | `maxmemory` 64 MB |
| Caddy | 64 MB | |

That is about 2 GB of limits, so the VPS has 4 GB: a 2 GB machine would leave nothing for the kernel, the page cache Kafka and PostgreSQL rely on, and image pulls during a deploy. Each container has its limit, so a leak restarts one container instead of the kernel picking a victim. `grafana/otel-lgtm` (stage 6) needs roughly another 1 GB; whether it fits is measured before that stage.

Redpanda speaks the same protocol and is lighter without a JVM, and `Confluent.Kafka` would not notice the swap. Apache Kafka stays, because the project's claims are about Kafka and the difference at this size, a few hundred megabytes, costs less as RAM than as a second broker to explain.

## Performance

Not measured yet. Stage 7 adds BenchmarkDotNet for the hot path (signature verification, serialization, the database write) and k6 load tests, with the hardware the numbers were taken on.

## Roadmap

| Stage | Scope | Status |
|---|---|---|
| 1 | Solution, Minimal API, validated options, logging, health checks, Compose, CI | done |
| 2 | Ingestion: per-provider endpoints, HMAC with two active secrets, timestamp window, dedup, webhook and outbox in one transaction, time-partitioned webhooks table | done |
| 3a | Publishing: Worker host, Kafka in Compose, outbox publisher with `NOTIFY` wake-up, rows marked published only after the broker's acknowledgement, event envelope with trace context | done |
| 3b | Delivery: subscriptions and fan-out consumer (offsets committed only after the delivery rows are stored), delivery executor working from PostgreSQL with a lease, an `HttpClient` from `IHttpClientFactory` with the standard resilience handler per subscriber host, signed outgoing requests, SSRF protection, scheduled retries with backoff, dead letters as a status, retention jobs | done |
| 3c | Protection and deployment: in-process rate limit on ingestion, images in GHCR, `deploy/compose.prod.yaml` with per-container memory limits, Caddy, a deploy script with rollback and `deploy.yml`, all run against local Docker | done |
| 3d | First deploy to a VPS: server setup, measured memory in this README | waits for a VPS |
| 4 | Admin API secured by Microsoft Entra ID (bearer tokens, app roles `admin` and `viewer`): tenants, providers, subscriptions, secret rotation, deliveries, replay | planned |
| 5 | Redis: tenant config and secret cache with invalidation, deduplication pre-check (read before the transaction, written only after the commit), distributed rate limiting | planned |
| 6 | Observability: OpenTelemetry traces across Kafka, metrics, Grafana | planned |
| 7 | Performance: BenchmarkDotNet and k6, numbers and hardware in this README | planned |
| 8 | Optional: delivery analytics in ClickHouse via the Kafka table engine, Grafana dashboard | optional |
| 9 | Optional: k3s, Helm chart and Argo CD on the VPS | optional |

## License

MIT, see [LICENSE](LICENSE).
