-- =============================================================================
-- V2 — subscription registry (FR7). Tracks the Webex/Meraki webhooks the gateway
-- created on a tenant's behalf. The per-tenant HMAC secret lives in tenant_secret.
-- =============================================================================
CREATE TABLE subscription (
    id          text        PRIMARY KEY,          -- provider webhook id (Webex) or local id (Meraki)
    tenant      text        NOT NULL,
    source      text        NOT NULL DEFAULT 'webex',
    resource    text        NOT NULL,             -- messages / memberships / ...
    event       text        NOT NULL,             -- created / updated / deleted / all
    filter      text,                             -- optional Webex filter (e.g. roomId=...)
    target_url  text        NOT NULL,
    status      text        NOT NULL DEFAULT 'active',
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_subscription_tenant ON subscription (tenant);
