# Credentials & external services

Everything Sluice talks to, where to get the credential, and which env var it maps to.
All secrets go in a local `.env` (copy from [`.env.example`](../.env.example)) — never
commit it. In Kubernetes they go into the chart's Secret (see
[`deploy/helm/README.md`](../deploy/helm/README.md)).

> Sluice stores every tenant secret **encrypted at rest** (AES-256-GCM) using
> `GATEWAY_MASTER_KEY`. Generate that first.

---

## 0. Gateway master key (required, no external service)

Encryption key for all per-tenant secrets. 32 random bytes, base64-encoded.

```bash
openssl rand -base64 32
```

→ `GATEWAY_MASTER_KEY`

---

## 1. Webex (primary event source)

You need a **bot** (to receive webhooks and call Webex APIs) and a **public HTTPS URL**
(Webex must reach your gateway).

### 1a. Create a bot and get its token
1. Sign in at <https://developer.webex.com> with your Webex account.
2. **My Webex Apps → Create a New App → Create a Bot.**
3. Give it a name, username and icon. Create it.
4. Copy the **Bot Access Token** shown once (a long-lived token).
   → `WEBEX_BOT_TOKEN`

### 1b. Webhook secret
Choose a random string; Sluice uses it to verify the `X-Webex-Signature` HMAC on every
delivery. The subscription API registers the webhook with this same secret.

```bash
openssl rand -hex 32
```
→ `WEBEX_WEBHOOK_SECRET`

### 1c. Public base URL
Webex calls `{PUBLIC_BASE_URL}/ingest/webex/{tenant}`. For local dev, tunnel it:

```bash
# e.g. with ngrok
ngrok http 8080
# use the https URL it prints
```
→ `PUBLIC_BASE_URL` (e.g. `https://abcd-1234.ngrok-free.app`)

### 1d. (Optional) OAuth integration for token refresh
If you use an **integration** (user OAuth) instead of a bot, Sluice refreshes the access
token on a 401 using a stored refresh token. Create an **Integration** under My Webex
Apps, with the scopes you need (e.g. `spark:messages_read`, `spark:rooms_read`). Record:
→ `WEBEX_OAUTH_CLIENT_ID`, `WEBEX_OAUTH_CLIENT_SECRET`, `WEBEX_OAUTH_REFRESH_TOKEN`
(stored encrypted via the tenant-secret API). A bot token alone does not need this.

### 1e. Subscribe (provision the webhook)
Once the gateway is running and reachable, create a subscription — this calls Webex to
register the webhook pointing back at your `PUBLIC_BASE_URL`:

```bash
curl -X POST http://localhost:8080/api/tenants/dev/subscriptions \
  -H 'content-type: application/json' \
  -d '{"source":"webex","resource":"messages","event":"created","targetUrl":null}'
```

---

## 2. Meraki (second event source, optional)

Meraki webhooks carry a `sharedSecret` in the body (there is no signature header).

1. Dashboard → **Network-wide → Configure → Alerts → Webhooks**.
2. Add an **HTTP server**: URL `{PUBLIC_BASE_URL}/ingest/meraki/{tenant}`, and set a
   **shared secret**.
   → `MERAKI_WEBHOOK_SECRET` (Sluice compares it in constant time and **redacts it**
   before storing the event).
3. (Optional) A Meraki **API key** (Dashboard → My profile → API access) if you later
   enrich alerts. → `MERAKI_API_KEY`.

Meraki alerts are self-contained — the gateway does not call back to hydrate them.

---

## 3. Webex Messaging MCP server (for the DLQ triage agent, optional)

The agent posts RCA cards through the **official Webex Messaging MCP server** (the
governed path). It requires:
1. A Control Hub admin to **enable MCP** for the org (Webex Control Hub → the MCP/AI
   settings; see <https://developer.webex.com/mcp>).
2. An access token with the **`spark:mcp`** scope (from your bot/integration).
   → `WEBEX_MCP_TOKEN`
3. The space (room) id to post into. → `AGENT_WEBEX_ROOM_ID`

If MCP is not enabled, the agent falls back to the Webex REST API using
`WEBEX_BOT_TOKEN` + `AGENT_WEBEX_ROOM_ID`, or to a dry-run if neither is set.

---

## 4. OpenAI (for the DLQ triage agent, optional)

1. <https://platform.openai.com> → **API keys → Create new secret key.**
   → `OPENAI_API_KEY`
2. (Optional) pick a model → `OPENAI_MODEL` (default `gpt-4o-mini`).

Without a key the agent uses its deterministic heuristic backend, so it still runs and
its eval suite still gates CI.

---

## Summary table

| Service | Env var(s) | Required for |
|---------|-----------|--------------|
| (none) | `GATEWAY_MASTER_KEY` | **always** — secret encryption |
| Webex bot | `WEBEX_BOT_TOKEN` | calling Webex APIs (hydration) |
| Webex webhook | `WEBEX_WEBHOOK_SECRET`, `PUBLIC_BASE_URL` | receiving + verifying webhooks |
| Webex OAuth | `WEBEX_OAUTH_CLIENT_ID/SECRET/REFRESH_TOKEN` | token refresh (integrations only) |
| Meraki | `MERAKI_WEBHOOK_SECRET` (`MERAKI_API_KEY`) | Meraki source |
| Webex MCP | `WEBEX_MCP_TOKEN`, `AGENT_WEBEX_ROOM_ID` | agent posting (governed) |
| OpenAI | `OPENAI_API_KEY` | agent real LLM diagnosis |
