# Closing the loop & the optional integrations

This document explains how the two demo caveats were removed and how to finish wiring
the three optional integrations (Webex OAuth refresh, Webex Messaging MCP, Meraki).

---

## Caveat 1 — the Approve/Reject buttons now trigger the replay

**Before:** the agent ran as a one-shot CLI with an in-process (`MemorySaver`)
checkpointer. It posted the RCA card and exited, so a button click had nothing to
resume. The approve→replay path could only be shown with `--decision`.

**Now:** a durable, event-driven closed loop.

```
Webex card click (Action.Submit)
      │  attachmentActions:created webhook
      ▼
gateway  /ingest/webex/{tenant}      (HMAC-verified, generic ingest path)
      │  ledger + transactional outbox
      ▼
Kafka   webex.attachmentactions
      │
      ▼
agent (serve)  ── fetch GET /attachment/actions/{id} → inputs{taskId, sluiceAction}
      │  Command(resume=decision) on thread_id=taskId
      ▼
LangGraph (PostgresSaver)  → approve → policy-governed replay   | reject → close
```

Key pieces:

- **Durable checkpointer.** `graph.py` uses `PostgresSaver` when `AGENT_CHECKPOINT_DSN`
  is set (falls back to `MemorySaver` otherwise, so evals/CLI still run). Graph state is
  persisted in Postgres under `thread_id = task_id`, so a graph interrupted in one
  process can be resumed by **another process or after a restart**.
- **No gateway code change.** `attachmentActions` events carry all the required envelope
  fields, so they ride the existing ingest → ledger → outbox → Kafka pipeline and land on
  `webex.attachmentactions`. Only a webhook registration is needed (below).
- **`serve` mode** (`python -m sluice_agent.main --serve`, the default command of the
  `agent` compose service) runs two consumers over one durable graph:
  1. *triage* — reads new `*.DLQ` records, diagnoses, posts one card, interrupts;
  2. *approvals* — reads `webex.attachmentactions`, fetches the click inputs, resumes.
- **Triage dedupe.** One open approval per failing resource `(origTopic, key)`: repeated
  dead-letters of the same resource (or an approved replay that fails again) do not spawn
  a new card until the open one is resolved.

### Run it

```bash
docker compose up -d agent          # starts the serve loop (durable, restart-safe)

# one-time: register the button-click webhook for the tenant
curl -X POST http://localhost:8080/api/tenants/dev/subscriptions \
  -H 'content-type: application/json' \
  -d '{"resource":"attachmentActions","event":"created"}'
```

Now click **Approve** on an RCA card in Webex → the agent resumes that task and runs the
replay. Reject → the task closes. Both are written to the audit log.

### Operator / recovery CLI

Resume a specific interrupted task out-of-band (same durable checkpointer):

```bash
docker run --rm --network sluice_default --env-file .env \
  -e AGENT_CHECKPOINT_DSN=postgresql://gateway:gateway@postgres:5432/gateway \
  sluice-agent --resume <taskId> --decision approve
```

---

## Caveat 2 — the deployment is ephemeral

Two separate concerns:

1. **The public URL.** `atop-reverence-upheaval.ngrok-free.dev` is your ngrok account's
   **reserved free static (dev) domain** — it does *not* change when ngrok restarts.
   Always start the tunnel bound to it so it is reused:

   ```bash
   ngrok http 8080 --url=atop-reverence-upheaval.ngrok-free.dev
   ```

2. **The stack only runs while this machine/Docker/ngrok are up, and the keys were shared
   in chat.** This is inherent to a laptop demo. To remove it fully:
   - **Deploy** to a real environment — a Helm/kind chart is in [`deploy/`](../deploy).
     There the gateway gets a stable ingress hostname (no tunnel) and runs 24/7.
   - **Rotate** the OpenAI key and the Webex bot token (they were pasted in chat), then
     store secrets in your platform's secret manager, not `.env`.

---

## Optional integration 1 — Webex OAuth refresh (long-lived auth)

The gateway already supports it (`TokenProvider.refresh()`): on a `401` from Webex it
exchanges a refresh token for a fresh access token. It just needs credentials.

1. developer.webex.com → **My Webex Apps** → **Create an Integration**.
2. Redirect URI: any URL you control (e.g. `http://localhost:8080/oauth`). Scopes:
   `spark:messages_read spark:messages_write spark:rooms_read spark:memberships_read`.
3. Complete the OAuth authorization-code flow once to obtain a **refresh token**
   (authorize in the browser, exchange the `code` at `POST /v1/access_token`).
4. Put the three values in `.env` (already wired into `docker-compose.yml`):

   ```
   WEBEX_OAUTH_CLIENT_ID=...
   WEBEX_OAUTH_CLIENT_SECRET=...
   WEBEX_OAUTH_REFRESH_TOKEN=...
   ```

5. `docker compose up -d --force-recreate gateway-core`. The static bot token remains the
   default; the OAuth path kicks in automatically on a `401`.

---

## Optional integration 2 — Webex Messaging MCP (governed posting path)

The agent prefers the official Webex Messaging MCP server over raw REST when a token is
present (`tools/webex.py::_post_via_mcp`, falls back to REST on any mismatch). Verified
against developer.webex.com/mcp/docs/messaging-mcp-server:

- **Server URL:** `https://mcp.webexapis.com/mcp/webex-messaging` (the `WEBEX_MCP_URL` default).
- **Auth:** a Webex **OAuth bearer token** (user-authorized; the server acts on behalf of
  the authenticated user) with the **`spark:mcp`** scope plus the messaging scopes.
  Minimum for posting a card: `spark:mcp spark:messages_write` (add `spark:rooms_read` to
  be safe). A plain bot token is **not confirmed** to work — use the OAuth token.
- **Send/card tool:** `webex-create-message` (supports adaptive-card attachments).
- **Transport (verified against the installed `mcp` SDK):** streamable HTTP. Build an
  auth'd client with `create_mcp_http_client(headers={"Authorization": "Bearer <token>"})`
  and pass it to `streamable_http_client(url, http_client=...)` — the function takes a
  pre-built client, **not** a `headers=` kwarg, and yields a `(read, write)` pair (the
  older `streamablehttp_client` name / 3-tuple no longer exist). See `_post_via_mcp`.
- **Token must be resource-bound (RFC 8707).** The MCP server is its own OAuth
  *protected resource* and authorization server. Its metadata
  (`https://mcp.webexapis.com/.well-known/oauth-protected-resource/mcp/webex-messaging`)
  declares `resource = https://mcp.webexapis.com/mcp/webex-messaging`,
  `authorization_servers = ["https://mcp.webexapis.com"]`, `required_scopes = ["spark:mcp"]`,
  and the AS metadata requires **PKCE (S256)**. A plain Webex OAuth token (no `resource`)
  is rejected. The authorize + token requests must include
  `resource=https://mcp.webexapis.com/mcp/webex-messaging` and a PKCE `code_challenge`/
  `code_verifier`.
- **Admin enablement (Control Hub → Apps → Agentic Apps → Webex Messaging):**
  - *General* tab: Access = **Allowed for all users**.
  - *Tools* tab: enable **Create Webex Message** (+ others as needed).
  - *Authentication* tab: set **Authentication type = OAuth 2.0 Authorization Code**
    (not "Webex Service App" — that is org-machine identity, not a bearer-token client
    path) and configure it against your integration: Authorization endpoint
    `https://webexapis.com/v1/authorize`, Token endpoint
    `https://webexapis.com/v1/access_token`, auth method `client_secret_post`, your
    Client ID/Secret, and the `spark:*` scopes.
- **Current status for this deployment (blocked on Webex entitlement, not code).** Every
  configurable lever is done and verified: org Allowed-for-all-users, tools enabled, auth
  type OAuth 2.0 Authorization Code configured, and a **resource-bound + PKCE** token with
  `spark:mcp spark:messages_write spark:messages_read spark:rooms_read spark:memberships_read`.
  The server **authenticates** the token (no 401, no `WWW-Authenticate` challenge) and then
  returns **HTTP 403 `ACCESS_DENIED`** (JSON-RPC `-32003`:
  *"You don't have access to this MCP server yet. Ask your administrator to enable it for
  your account or organization."*). A 403-after-auth is an **account/org entitlement**
  decision at Webex's runtime — likely license-gated or still provisioning — and cannot be
  resolved client-side. The agent transparently falls back to the REST path and posts
  cards normally, so nothing is lost functionally. Re-test with the `initialize` probe in
  `_post_via_mcp` once Webex entitlement clears.

### Steps (this reuses the OAuth flow from integration 1)

1. **Org admin** enables the Messaging MCP server in Webex Control Hub (Provisioning on
   Control Hub). Without this, `spark:mcp` won't be grantable.
2. Add `spark:mcp` (and the messaging scopes above) to your integration's **Scopes**.
3. Re-run the OAuth authorization-code flow (same as integration 1) but request
   `spark:mcp` in the `scope` — the resulting **access token** is your `WEBEX_MCP_TOKEN`.
4. Set in `.env`:

   ```
   WEBEX_MCP_TOKEN=<oauth access token with spark:mcp>
   WEBEX_MCP_URL=https://mcp.webexapis.com/mcp/webex-messaging   # default
   AGENT_WEBEX_ROOM_ID=<room id>                                 # already set
   ```

5. `docker compose up -d --force-recreate agent`. Card posts now go through the governed
   MCP path (`webex-create-message`); the audit log records `post_message` either way,
   and it falls back to REST automatically if MCP is unavailable.

---

## Optional integration 3 — Meraki (second event source)

Verified locally end-to-end: a signed alert is accepted (`202`), deduped on `alertId`,
the `sharedSecret` is redacted before storage/publish, and it lands on `meraki.alerts`.

1. Set a shared secret in `.env` (already wired, seeded per tenant at startup):

   ```
   MERAKI_WEBHOOK_SECRET=<your-secret>
   ```

2. In the Meraki dashboard, add a webhook receiver pointing at
   `https://<public-url>/ingest/meraki/<tenant>` and set its shared secret to the same
   value.
3. `docker compose up -d --force-recreate gateway-core`.

Local smoke test:

```bash
curl -X POST http://localhost:8080/ingest/meraki/dev -H 'content-type: application/json' \
  -d '{"sharedSecret":"<your-secret>","alertId":"a1","alertType":"Motion detected",
       "occurredAt":"2026-12-28T13:44:00.000Z","deviceName":"front-door-cam"}'
# → 202; a second identical POST is deduped on alertId.
```
