package com.arsalnez.sluice.gateway.sink;

/**
 * Where a hydrated resource is written. Downstream consumers own the real domain
 * logic; the gateway just delivers. The write must be idempotent in {@code resourceId}
 * so a re-delivered event never produces a duplicate side-effect.
 */
public interface Sink {
    void write(String topic, String resource, String resourceId, String event, String hydratedJson);
}
