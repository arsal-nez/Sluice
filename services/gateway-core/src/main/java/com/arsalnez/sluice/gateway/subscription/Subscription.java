package com.arsalnez.sluice.gateway.subscription;

import java.time.OffsetDateTime;

/** A webhook the gateway manages on a tenant's behalf. */
public record Subscription(
        String id,
        String tenant,
        String source,
        String resource,
        String event,
        String filter,
        String targetUrl,
        String status,
        OffsetDateTime createdAt
) {}
