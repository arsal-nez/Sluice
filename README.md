# Sluice — Webex Event Gateway

A production-grade service that receives **Webex** (and **Meraki**) webhooks, verifies
their signatures over the raw bytes, de-duplicates them, and turns them into durable,
replayable **Kafka** event streams for downstream apps.

It is a small, honest version of the platform the Cisco Webex Developer Platform team
runs in production: a thin, fast **ingest edge** and a set of **asynchronous consumers**,
with Kafka as the durable buffer between them.

> Status: **feature-complete.** Reliability core, resilience (retries/DLQ/`Retry-After`/
> OAuth refresh), platform APIs (subscriptions, replay, OpenAPI), Meraki source,
> full observability stack, polyglot consumers, CI + Helm, and the governed DLQ-triage
> agent are all implemented. See [Roadmap](#roadmap).
>
> **Run it:** [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) · **Credentials:**
> [`docs/CREDENTIALS.md`](docs/CREDENTIALS.md) · **Agent:** [`agent/README.md`](agent/README.md)

---

## Why this exists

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

## Architecture (reliability core)

```
 Webex Cloud ─┐
              ├─►  Ingest edge (Spring Boot, virtual threads)          Postgres
 Meraki Cloud ┘     • read RAW bytes → verify HMAC / shared secret      ├─ processed_event  (idempotency ledger)
                    • INSERT ledger + outbox in ONE transaction  ───────┤
                    • return 202 in < 100 ms (no Webex call inline)      └─ outbox          (transactional outbox)
                           │
                    Outbox relay  ── publish committed rows ──►  Kafka (KRaft)
                                      keyed by data.id                 │  per-resource topics: webex.messages, …
                                                                       ▼
                                                              Sample consumer (logs)
```

The edge does the minimum to accept an event safely and returns 202 immediately.
Everything slow or failure-prone (calling Webex back, writing to sinks) happens in
consumers that retry independently — so a Webex slowdown can never disable the webhook.

### Full system

```
 ingest edge ─► Kafka ─► hydration consumer ─► Webex API (RestClient)
                            │                    • circuit breaker (resilience4j)
                            │                    • 401 → OAuth token refresh
                            │                    • 429 → Retry-After-aware limiter
                            ├─ transient/too-slow ─► .retry.5s ─► .retry.1m ─► consumer re-tries
                            └─ permanent / exhausted ─────────────────────────► *.DLQ
                                                                                   │
   Platform APIs (springdoc/OpenAPI):                                              ▼
     • POST /api/tenants/{t}/subscriptions   (provisions the Webex webhook)   DLQ triage agent
     • POST /api/tenants/{t}/replay          (by offset or timestamp)         (LangGraph + OpenAI,
                                                                               policy-governed,
   Observability: Micrometer → OTLP → OTel Collector → Jaeger;                 human approval)
                  /actuator/prometheus → Prometheus → Grafana; Loki + Promtail
```

Meraki is a second source: its `sharedSecret` is verified (constant-time) and **redacted**
before storage; alerts are self-contained (no hydration callback) and deduped on `alertId`.

### Reliability patterns

| Pattern | What it buys |
| --- | --- |
| **Raw-body HMAC, verified before parse** | tamper-proof ingest; constant-time compare; case-insensitive headers (HTTP/2) |
| **Idempotency ledger** (`ON CONFLICT DO NOTHING`) | duplicate deliveries acked as 202 no-ops; zero duplicate events |
| **Transactional outbox** | DB commit and Kafka publish can never diverge (no dual-write loss) |
| **Partition by `data.id`** | one resource stays on one partition → ordering |
| **Idempotent Kafka producer** (`acks=all`, EOS idempotence) | no producer-retry duplicates into Kafka |

## Quickstart

Requirements: **Docker Desktop** (that's it — the Java service builds inside Docker).

```bash
cp .env.example .env
# Generate the master key used to encrypt tenant secrets at rest:
#   openssl rand -base64 32      -> paste into GATEWAY_MASTER_KEY
# Set WEBEX_WEBHOOK_SECRET to the secret you'll use when creating the Webex webhook.

docker compose up --build
```

This starts Kafka (KRaft), Postgres, Redis and the gateway edge. On startup the gateway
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

Send it 3× — you'll get `202` every time, but the ledger, outbox and Kafka topic each
hold the event exactly once. Watch it flow:

```bash
docker compose logs -f gateway-core   # look for "consumed topic=webex.messages ..."
```

Health & metrics: <http://localhost:8080/actuator/health>,
<http://localhost:8080/actuator/prometheus>.

## Repository layout

```
Sluice/
├── docker-compose.yml                    # core: Kafka (KRaft) + Postgres + Redis + edge
├── docker-compose.observability.yml      # OTel Collector + Jaeger + Prometheus + Grafana + Loki
├── docker-compose.consumers.yml          # Python + Node sample consumers
├── .env.example                          # all configuration, documented
├── services/
│   └── gateway-core/                     # Java 21 + Spring Boot 3 ingest edge
│       ├── src/main/java/com/arsalnez/sluice/gateway/
│       │   ├── ingest/  outbox/  tenant/  kafka/  crypto/   # reliability core
│       │   ├── consumer/                 # hydration, retry router, retry/DLQ consumers
│       │   ├── webex/                     # RestClient, circuit breaker, Retry-After limiter, OAuth refresh
│       │   ├── subscription/  replay/    # platform APIs
│       │   └── web/                       # RFC-7807 error handling
│       └── src/test/java/…               # HMAC known-answer + Testcontainers dedupe proof
├── consumers/{python,node}/              # polyglot sample consumers
├── agent/                                # DLQ triage agent (LangGraph + OpenAI, policy + evals)
├── deploy/
│   ├── observability/                    # Prometheus/Grafana/Loki/OTel configs + dashboard
│   └── helm/sluice/                      # Helm chart for kind/minikube
├── .github/workflows/                    # CI + nightly OpenAPI drift canary
└── docs/                                 # DEPLOYMENT.md, CREDENTIALS.md
```

## Tests

```bash
# Unit tests (no Docker-in-Docker needed):
docker run --rm -v "$PWD/services/gateway-core":/app -w /app \
  maven:3.9-eclipse-temurin-21 mvn -B -Dtest=SignatureVerifierTest test

# Full suite incl. Testcontainers (real Kafka + Postgres) runs in CI.
```

The integration test proves the headline metric: **a webhook delivered 3× yields exactly
one ledger row, one outbox row, and one Kafka record.**

## Roadmap

- [x] Reliability core: ingest edge, idempotency ledger, transactional outbox, Kafka, sample consumer, docker-compose
- [x] HMAC known-answer tests + Testcontainers dedupe/outbox proof
- [x] Resilience: retry topics, DLQ, `Retry-After`-aware limiter, OAuth token refresh, circuit breaker
- [x] Platform APIs: subscription CRUD + replay + OpenAPI
- [x] Meraki second source (`sharedSecret` in body, redaction, dedupe on `alertId`)
- [x] Observability: OpenTelemetry traces, Prometheus, Grafana, Jaeger, Loki
- [x] Polyglot sample consumers: Python + Node/TypeScript
- [x] CI (GitHub Actions) + Helm chart for kind/minikube
- [x] DLQ-triage agent (LangGraph + OpenAI) with MCP policy layer + eval suite
- [x] Deployment guide + credentials/setup guide

See [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md) and [`docs/CREDENTIALS.md`](docs/CREDENTIALS.md).

## License

MIT — see [LICENSE](LICENSE).
