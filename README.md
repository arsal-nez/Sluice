# Sluice — Webex Event Gateway

A production-grade service that receives **Webex** (and **Meraki**) webhooks, verifies
their signatures over the raw bytes, de-duplicates them, and turns them into durable,
replayable **Kafka** event streams for downstream apps.

It is a small, honest version of the platform the Cisco Webex Developer Platform team
runs in production: a thin, fast **ingest edge** and a set of **asynchronous consumers**,
with Kafka as the durable buffer between them.

> Status: **active build.** The reliability core (ingest edge → idempotency → outbox →
> Kafka → consumer) is implemented and tested. Resilience, platform APIs, Meraki,
> observability, polyglot consumers, CI/Helm and the DLQ-triage agent follow — see
> [Roadmap](#roadmap).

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
├── docker-compose.yml           # Kafka (KRaft) + Postgres + Redis + edge
├── .env.example                 # all configuration, documented
├── services/
│   └── gateway-core/            # Java 21 + Spring Boot 3 ingest edge
│       ├── src/main/java/com/arsalnez/sluice/gateway/
│       │   ├── ingest/          # controller, signature verifier, ingest service
│       │   ├── outbox/          # ledger writer (tx), outbox relay
│       │   ├── tenant/          # encrypted per-tenant secrets + dev bootstrap
│       │   ├── kafka/           # topic naming + on-demand provisioning
│       │   ├── consumer/        # sample logging consumer
│       │   └── crypto/          # AES-256-GCM secret cipher
│       └── src/test/java/…      # HMAC known-answer + Testcontainers dedupe proof
└── (coming) consumers/ agent/ deploy/ docs/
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
- [ ] Resilience: retry topics, DLQ, `Retry-After`-aware limiter, OAuth token refresh
- [ ] Platform APIs: subscription CRUD + replay + OpenAPI
- [ ] Meraki second source (`sharedSecret` in body, dedupe on `alertId`)
- [ ] Observability: OpenTelemetry traces, Prometheus, Grafana, Jaeger, Loki
- [ ] Polyglot sample consumers: Python + Node/TypeScript
- [ ] CI (GitHub Actions) + Helm chart for kind/minikube
- [ ] DLQ-triage agent (LangGraph + OpenAI) with MCP policy layer + eval suite
- [ ] Deployment guide + credentials/setup guide

See [`docs/`](docs/) (added as milestones land) for the PRD, architecture, and design notes
distilled from the project brief.

## License

MIT — see [LICENSE](LICENSE).
