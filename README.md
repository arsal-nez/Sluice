# Sluice — Webex Event Gateway

A production-grade service that receives **Webex** (and **Meraki**) webhooks, verifies
their signatures over the raw bytes, de-duplicates them, and turns them into durable,
replayable **Kafka** event streams for downstream apps.

It is a small, honest version of the platform the Cisco Webex Developer Platform team
runs in production: a thin, fast **ingest edge** and a set of **asynchronous consumers**,
with Kafka as the durable buffer between them — plus a **governed, human-approved agent**
that triages anything that ends up dead-lettered.

> **Status: feature-complete.** Reliability core, resilience (retries / DLQ / `Retry-After` /
> OAuth refresh), platform APIs (subscriptions, replay, OpenAPI), Meraki source,
> full observability stack, polyglot consumers, CI + Helm, and the governed DLQ-triage
> agent are all implemented. See the [Roadmap](#roadmap).
>
> **Run it:** [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) · **Credentials:**
> [`docs/CREDENTIALS.md`](docs/CREDENTIALS.md) · **Agent:** [`agent/README.md`](agent/README.md)

---

## In one minute: what does this actually do?

A webhook is just an HTTP POST that a service (Webex, Meraki) sends you the instant
something happens — "a message was posted", "a camera saw motion". Receiving them
*reliably* is deceptively hard, and almost everyone gets it wrong.

**Sluice is the bouncer, mailroom, and conveyor belt for those webhooks:**

1. **Bouncer** — when a webhook arrives, Sluice checks it's genuinely from Webex
   (a cryptographic signature over the *exact* bytes), and ignores anything it has
   already seen (so a message is never processed twice).
2. **Mailroom** — it writes the event to a database and says "got it" (`HTTP 202`) in
   **under 100 ms**. It never does slow work while the sender waits — because if you're
   slow, Webex *disables your webhook* after 100 failures in 5 minutes.
3. **Conveyor belt** — the slow work (calling APIs back, retrying, etc.) happens
   afterwards, off to the side, on **Kafka** — a durable queue. If a step fails it
   retries on its own; if it keeps failing it's set aside in a "dead-letter" tray
   instead of blocking everything behind it.
4. **Supervisor (the agent)** — when something lands in the dead-letter tray, an
   AI agent investigates, writes a plain-language root-cause, and posts it as a card
   in Webex with **Approve / Reject** buttons. Nothing is retried until a human taps
   Approve. The AI can *suggest*, but it can never *act* on its own.

The whole point: **the sender gets an instant, safe "yes", and all the fragile work
happens where it can fail and recover without anyone noticing.**

## Why it exists

Every team that integrates with Webex rebuilds the same fragile plumbing and usually
gets it wrong. A correct Webex webhook integration must:

- expose a public HTTPS endpoint and **return 2xx fast** (Webex disables a webhook after
  100 failed deliveries in 5 minutes);
- verify an **HMAC signature over the raw request bytes** (a JSON parser mutates the bytes
  before you can hash them — the #1 cause of broken integrations);
- **de-duplicate** deliveries (Webex can send the same event more than once);
- re-fetch the full resource while honouring **HTTP 429 / `Retry-After`**;
- **replay** missed events after an outage.

Sluice solves this once, as a reusable, multi-tenant platform service.

## Architecture

### The reliability core (the hot path)

The edge does the absolute minimum to accept an event safely, then returns `202`
immediately. The ledger insert and the outbox insert happen in **one database
transaction**, so the "we recorded it" and "we'll publish it" decisions can never
disagree. A separate relay publishes committed rows to Kafka.

```mermaid
flowchart LR
    W[Webex Cloud]
    M[Meraki Cloud]

    subgraph EDGE["Ingest edge — Spring Boot, virtual threads"]
        V["1. Read RAW bytes<br/>verify HMAC / shared secret"]
        T["2. INSERT ledger + outbox<br/>in ONE transaction"]
        R["3. Return 202 in &lt; 100 ms<br/>(no Webex call inline)"]
        V --> T --> R
    end

    subgraph PG["PostgreSQL"]
        LED[("processed_event<br/>idempotency ledger")]
        OUT[("outbox<br/>transactional outbox")]
    end

    REL["Outbox relay<br/>publishes committed rows<br/>keyed by data.id"]
    K{{"Kafka (KRaft)<br/>webex.messages, meraki.alerts, …"}}
    C["Sample consumer"]

    W --> V
    M --> V
    T --> LED
    T --> OUT
    OUT --> REL --> K --> C
```

Because the edge never calls Webex back inline, **a Webex slowdown can never disable the
webhook** — the slow work is someone else's problem, on the other side of Kafka.

### The full system (what happens after Kafka)

Everything slow or failure-prone — calling Webex back to fetch the full resource,
writing to sinks — runs in consumers that retry independently. Failures walk a
staged-backoff ladder; permanent or exhausted failures are dead-lettered, where the
agent picks them up.

```mermaid
flowchart TD
    K{{"Kafka — per-resource topics"}}
    HC["Hydration consumer"]
    WEBEX["Webex API (RestClient)<br/>• circuit breaker (resilience4j)<br/>• 401 → OAuth token refresh<br/>• 429 → Retry-After-aware limiter"]

    K --> HC --> WEBEX

    HC -->|"transient / too slow"| R5[".retry.5s"]
    R5 --> R1[".retry.1m"]
    R1 -->|"re-try"| HC
    HC -->|"permanent / exhausted"| DLQ[("*.DLQ")]
    R1 -->|"exhausted"| DLQ

    DLQ --> AGENT

    subgraph AGENT["DLQ triage agent — LangGraph + OpenAI"]
        A1["policy-governed · human approval"]
    end

    subgraph API["Platform APIs (springdoc / OpenAPI)"]
        S1["POST /api/tenants/{t}/subscriptions<br/>provisions the Webex webhook"]
        S2["POST /api/tenants/{t}/replay<br/>by offset or timestamp"]
    end

    subgraph OBS["Observability"]
        O1["Micrometer → OTLP → OTel Collector → Jaeger"]
        O2["/actuator/prometheus → Prometheus → Grafana"]
        O3["Loki + Promtail"]
    end
```

Meraki is a **second source**: its `sharedSecret` is verified (constant-time) and
**redacted** before storage; alerts are self-contained (no hydration callback) and
deduped on `alertId`.

### The closed loop: human-approved replay

Dead-letters don't just sit there. The agent diagnoses each one and posts an Adaptive
Card to Webex. The **Approve** button is itself a Webex webhook — it rides the *same*
ingest → ledger → outbox → Kafka pipeline back into the agent, which resumes a durable
LangGraph that was paused at an `interrupt()`. The replay is a guarded write: blocked
until an approval is on record.

```mermaid
sequenceDiagram
    participant H as Human (Webex)
    participant G as Gateway (ingest)
    participant K as Kafka
    participant A as Agent (LangGraph + PostgresSaver)

    Note over A: a DLQ event arrives
    A->>H: post RCA Adaptive Card (Approve / Reject)
    A-->>A: interrupt() — persist state, stop
    H->>G: taps Approve (attachmentActions webhook, HMAC-verified)
    G->>K: webex.attachmentactions (ledger + outbox)
    K->>A: resume thread_id = taskId
    A->>A: policy check: replay = write → needs approval ✓
    A->>G: scoped replay of the one failed resource
```

## Reliability patterns

| Pattern | What it buys |
| --- | --- |
| **Raw-body HMAC, verified before parse** | tamper-proof ingest; constant-time compare; case-insensitive headers (HTTP/2) |
| **Idempotency ledger** (`ON CONFLICT DO NOTHING`) | duplicate deliveries acked as `202` no-ops; zero duplicate events |
| **Transactional outbox** | DB commit and Kafka publish can never diverge (no dual-write loss) |
| **Relay claims rows `FOR UPDATE SKIP LOCKED`** | multiple gateway instances relay concurrently, no double-publish |
| **Partition by `data.id`** | one resource stays on one partition → ordering preserved |
| **Idempotent Kafka producer** (`acks=all`, EOS idempotence) | no producer-retry duplicates into Kafka |
| **Staged retry → DLQ** (`.retry.5s → .retry.1m → .DLQ`) | a poison message never blocks the main partition |
| **Agent: model proposes, policy disposes** | an LLM can label a failure but can never trigger a replay — prompt-injection-proof |

## Quickstart

Requirements: **Docker Desktop** — that's it. The Java service builds inside Docker, so
you need **no local JDK, Maven, Python, or Node.**

```bash
cp .env.example .env
# Generate the master key used to encrypt tenant secrets at rest:
#   openssl rand -base64 32      -> paste into GATEWAY_MASTER_KEY
# Set WEBEX_WEBHOOK_SECRET to the secret you'll use when creating the Webex webhook.

docker compose up --build
```

This starts Kafka (KRaft), Postgres, Redis, and the gateway edge. On startup the gateway
auto-provisions a `dev` tenant from `WEBEX_WEBHOOK_SECRET` so you can send webhooks
immediately.

### Send a signed test delivery

```bash
BODY='{"id":"wh1","resource":"messages","event":"created","created":"2026-12-28T10:00:00.000Z","data":{"id":"msg-123"}}'
SECRET='<your WEBEX_WEBHOOK_SECRET>'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $2}')

curl -sS -i -X POST http://localhost:8080/ingest/webex/dev \
  -H "Content-Type: application/json" \
  -H "X-Webex-Signature: $SIG" \
  --data "$BODY"
# -> HTTP/1.1 202
```

Send it **3×** — you'll get `202` every time, but the ledger, outbox, and Kafka topic each
hold the event **exactly once**. Watch it flow:

```bash
docker compose logs -f gateway-core   # look for "consumed topic=webex.messages ..."
```

Health & metrics: <http://localhost:8080/actuator/health>,
<http://localhost:8080/actuator/prometheus>. OpenAPI/Swagger UI:
<http://localhost:8080/swagger-ui.html>.

### Run the agent (optional)

```bash
docker compose up -d agent          # durable, restart-safe closed-loop serve mode

# one-time: register the Approve/Reject button-click webhook for the tenant
curl -X POST http://localhost:8080/api/tenants/dev/subscriptions \
  -H 'content-type: application/json' \
  -d '{"resource":"attachmentActions","event":"created"}'
```

Without Webex/OpenAI credentials the agent still runs end-to-end: card posting becomes a
**dry-run** (logged to the audit log) and diagnosis falls back to a heuristic. See
[`agent/README.md`](agent/README.md).

## Repository layout

```
Sluice/
├── docker-compose.yml                    # core: Kafka (KRaft) + Postgres + Redis + edge + agent
├── docker-compose.observability.yml      # OTel Collector + Jaeger + Prometheus + Grafana + Loki
├── docker-compose.consumers.yml          # Python + Node sample consumers
├── .env.example                          # all configuration, documented
├── services/
│   └── gateway-core/                     # Java 21 + Spring Boot 3.4 ingest edge
│       ├── src/main/java/com/arsalnez/sluice/gateway/
│       │   ├── ingest/  outbox/  tenant/  kafka/  crypto/   # reliability core
│       │   ├── consumer/                 # hydration, retry router, retry/DLQ consumers
│       │   ├── webex/                    # RestClient, circuit breaker, Retry-After limiter, OAuth refresh
│       │   ├── subscription/  replay/    # platform APIs
│       │   └── web/                      # RFC-7807 error handling
│       └── src/test/java/…               # HMAC known-answer + Testcontainers dedupe proof
├── consumers/{python,node}/              # polyglot sample consumers
├── agent/                                # DLQ triage agent (LangGraph + OpenAI, policy + evals)
├── deploy/
│   ├── observability/                    # Prometheus/Grafana/Loki/OTel configs + dashboard
│   └── helm/sluice/                      # Helm chart for kind/minikube
├── .github/workflows/                    # CI + nightly OpenAPI drift canary
└── docs/                                 # DEPLOYMENT.md, CREDENTIALS.md, CLOSED_LOOP_AND_INTEGRATIONS.md
```

## Tech stack

| Layer | Choice |
| --- | --- |
| **Ingest edge** | Java 21 (virtual threads), Spring Boot 3.4, plain JDBC on the hot path |
| **Durable buffer** | Apache Kafka (KRaft mode, no ZooKeeper) |
| **State** | PostgreSQL (ledger, outbox, encrypted tenant secrets via Flyway migrations) |
| **Resilience** | resilience4j circuit breaker, staged retry topics, DLQ, `Retry-After` limiter |
| **Secrets** | AES-256-GCM encryption at rest; per-tenant HMAC + OAuth refresh tokens |
| **Agent** | Python, LangGraph (durable `PostgresSaver`), OpenAI, YAML policy engine |
| **Observability** | Micrometer + OpenTelemetry → Jaeger, Prometheus + Grafana, Loki + Promtail |
| **Delivery** | Docker Compose, Helm chart, GitHub Actions CI + nightly OpenAPI-drift canary |

## Tests

```bash
# Unit tests (no Docker-in-Docker needed):
docker run --rm -v "$PWD/services/gateway-core":/app -w /app \
  maven:3.9-eclipse-temurin-21 mvn -B -Dtest=SignatureVerifierTest test

# Full suite incl. Testcontainers (real Kafka + Postgres) runs in CI.
```

The integration test proves the headline guarantee: **a webhook delivered 3× yields
exactly one ledger row, one outbox row, and one Kafka record.** The agent ships a frozen
golden eval set that fails CI if diagnosis accuracy drops below the committed baseline.

## Roadmap

- [x] Reliability core: ingest edge, idempotency ledger, transactional outbox, Kafka, sample consumer, docker-compose
- [x] HMAC known-answer tests + Testcontainers dedupe/outbox proof
- [x] Resilience: retry topics, DLQ, `Retry-After`-aware limiter, OAuth token refresh, circuit breaker
- [x] Platform APIs: subscription CRUD + replay + OpenAPI
- [x] Meraki second source (`sharedSecret` in body, redaction, dedupe on `alertId`)
- [x] Observability: OpenTelemetry traces, Prometheus, Grafana, Jaeger, Loki
- [x] Polyglot sample consumers: Python + Node/TypeScript
- [x] CI (GitHub Actions) + Helm chart for kind/minikube
- [x] DLQ-triage agent (LangGraph + OpenAI) with policy layer + eval suite + durable closed loop

See [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md), [`docs/CREDENTIALS.md`](docs/CREDENTIALS.md),
and [`docs/CLOSED_LOOP_AND_INTEGRATIONS.md`](docs/CLOSED_LOOP_AND_INTEGRATIONS.md).

## License

MIT — see [LICENSE](LICENSE).
