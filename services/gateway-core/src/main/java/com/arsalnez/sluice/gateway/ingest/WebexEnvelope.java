package com.arsalnez.sluice.gateway.ingest;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * The Webex webhook envelope. The payload only <em>identifies</em> the resource
 * (via {@code data.id}); the full resource is fetched later by a hydration consumer.
 *
 * <p>Only the fields needed for routing + idempotency are mapped; everything else
 * is ignored and preserved verbatim in the outbox payload.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record WebexEnvelope(
        String id,          // the webhook id (top-level)
        String name,
        String resource,    // messages / memberships / rooms ...
        String event,       // created / updated / deleted
        String created,     // ISO-8601 delivery timestamp
        Data data
) {
    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Data(String id) {}

    public String resourceId() {
        return data == null ? null : data.id();
    }
}
