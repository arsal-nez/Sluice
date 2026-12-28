-- =============================================================================
-- V1 — ingest-side schema (Design tab, section "Data model")
-- =============================================================================

-- Idempotency ledger. The composite primary key IS the dedupe mechanism:
-- a duplicate webhook delivery hits the constraint and is acked as a no-op.
CREATE TABLE processed_event (
    tenant       text        NOT NULL,
    webhook_id   text        NOT NULL,
    resource_id  text        NOT NULL,                 -- data.id
    event        text        NOT NULL,                 -- created / updated / deleted
    created_at   timestamptz NOT NULL,                 -- webhook 'created'
    received_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, webhook_id, resource_id, event, created_at)
);

-- Transactional outbox. Written in the SAME transaction as the ledger row so
-- the DB commit and the Kafka publish can never diverge (no dual-write loss).
CREATE TABLE outbox (
    id            bigserial   PRIMARY KEY,
    tenant        text        NOT NULL,
    topic         text        NOT NULL,                -- e.g. webex.messages
    partition_key text        NOT NULL,                -- data.id (ordering key)
    payload       jsonb       NOT NULL,                -- the original webhook envelope
    source        text        NOT NULL DEFAULT 'webex',-- webex | meraki
    created_at    timestamptz NOT NULL DEFAULT now(),
    sent_at       timestamptz                          -- null until the relay publishes
);

-- The relay polls unsent rows oldest-first; index keeps that cheap.
CREATE INDEX idx_outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- Per-tenant secrets for signature verification + OAuth, encrypted at rest
-- (AES-256-GCM; the iv is prefixed to the ciphertext in these bytea columns).
CREATE TABLE tenant_secret (
    tenant         text NOT NULL,
    source         text NOT NULL DEFAULT 'webex',      -- webex | meraki
    webhook_secret bytea NOT NULL,                     -- encrypted HMAC / shared secret
    oauth_refresh  bytea,                              -- encrypted refresh token
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, source)
);
