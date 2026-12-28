# Deployment

Three ways to run Sluice, smallest first. Get your credentials from
[`CREDENTIALS.md`](CREDENTIALS.md) and put them in `.env` before you start.

- [A. Local with docker-compose](#a-local-with-docker-compose) — fastest
- [B. Kubernetes (kind / minikube)](#b-kubernetes-kind--minikube)
- [C. The DLQ triage agent](#c-the-dlq-triage-agent)

---

## A. Local with docker-compose

### 1. Configure

```bash
cp .env.example .env
# Generate the master key and paste it into .env as GATEWAY_MASTER_KEY:
openssl rand -base64 32
# Set WEBEX_WEBHOOK_SECRET and (optionally) WEBEX_BOT_TOKEN.
```

### 2. Start the core stack (gateway + Kafka + Postgres + Redis)

```bash
docker compose up --build -d
docker compose logs -f gateway-core      # wait for "Started GatewayCoreApplication"
curl -s localhost:8080/actuator/health   # {"status":"UP"}
```

Flyway runs the migrations on startup; Kafka topics are created on demand.

### 3. Smoke test — send a signed Webex webhook

The gateway verifies `X-Webex-Signature` (HMAC-SHA256 of the **raw body**). This script
signs a sample body with your `WEBEX_WEBHOOK_SECRET` and posts it to the `dev` tenant:

```bash
SECRET=$(grep '^WEBEX_WEBHOOK_SECRET=' .env | cut -d= -f2-)
BODY='{"id":"wh1","resource":"messages","event":"created","data":{"id":"MSG-1"}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "$SECRET" | sed 's/^.*= //')
curl -i -X POST localhost:8080/ingest/webex/dev \
  -H "content-type: application/json" \
  -H "x-webex-signature: $SIG" \
  --data "$BODY"
# Expect: HTTP/1.1 202 Accepted  (and a second identical POST is deduped — still 202,
# but only one event is produced to Kafka)
```

Watch it flow through: `docker compose logs -f gateway-core` shows the ledger write,
outbox relay, and the consumer logging the event.

### 4. Observability (optional overlay)

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml up --build -d
```

| UI | URL |
|----|-----|
| Grafana (dashboards provisioned) | <http://localhost:3000> (admin/admin) |
| Prometheus | <http://localhost:9090> |
| Jaeger (traces) | <http://localhost:16686> |

Metrics are scraped from `/actuator/prometheus`; traces go gateway → OTel Collector →
Jaeger; logs go via Promtail → Loki → Grafana.

### 5. Sample consumers (optional overlay)

```bash
docker compose -f docker-compose.yml -f docker-compose.consumers.yml up --build -d
```

Runs the Python (`confluent-kafka`) and Node (`kafkajs`) consumers against the same topics.

### Stop

```bash
docker compose down            # add -v to also drop volumes (data)
```

---

## B. Kubernetes (kind / minikube)

A single Helm chart deploys the gateway plus bundled Kafka/Postgres/Redis. Full steps in
[`../deploy/helm/README.md`](../deploy/helm/README.md). Short version:

```bash
kind create cluster --name sluice
docker build -t sluice-gateway-core:dev services/gateway-core
kind load docker-image sluice-gateway-core:dev --name sluice

helm install sluice ./deploy/helm/sluice \
  --set image.repository=sluice-gateway-core --set image.tag=dev \
  --set-string secrets.masterKey="$(openssl rand -base64 32)" \
  --set-string secrets.webexWebhookSecret="$(openssl rand -hex 32)"

kubectl port-forward svc/sluice-gateway-core 8080:8080
curl -s localhost:8080/actuator/health
```

For production, disable the bundled infra (`--set postgres.enabled=false` etc.) and point
the env URLs at managed Kafka/Postgres/Redis.

---

## C. The DLQ triage agent

See [`../agent/README.md`](../agent/README.md). In brief:

```bash
cd agent && pip install -r requirements.txt
KAFKA_BOOTSTRAP=localhost:29092 OPENAI_API_KEY=... python -m sluice_agent.main --limit 5
```

It reads `*.DLQ` topics, posts an RCA Adaptive Card to Webex, and waits for a human
Approve/Reject before replaying. Runs in dry-run with no Webex/OpenAI creds.

---

## Making the gateway reachable from Webex

Webex must reach `{PUBLIC_BASE_URL}/ingest/webex/{tenant}` over HTTPS. For local dev:

```bash
ngrok http 8080        # or: cloudflared tunnel --url http://localhost:8080
```

Put the printed HTTPS URL in `.env` as `PUBLIC_BASE_URL`, restart the gateway, then
create a subscription (registers the Webex webhook) — see
[`CREDENTIALS.md` §1e](CREDENTIALS.md#1e-subscribe-provision-the-webhook).

## CI/CD

`.github/workflows/ci.yml` runs on every push/PR: gateway-core `mvn verify` (unit +
Testcontainers integration), sample-consumer typecheck/compile, the agent's policy tests
+ eval gate, and (on `main`) builds and pushes the image to GHCR. OpenAPI drift is a
nightly informational canary.
