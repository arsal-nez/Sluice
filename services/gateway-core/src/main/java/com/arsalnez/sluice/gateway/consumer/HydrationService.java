package com.arsalnez.sluice.gateway.consumer;

import com.arsalnez.sluice.gateway.sink.Sink;
import com.arsalnez.sluice.gateway.webex.RetryAfterLimiter;
import com.arsalnez.sluice.gateway.webex.TokenProvider;
import com.arsalnez.sluice.gateway.webex.WebexCallException;
import com.arsalnez.sluice.gateway.webex.WebexClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Shared hydration pipeline used by both the main-topic consumer and the retry-topic
 * consumer (FR5/FR6). Fetches the full Webex resource, writes it to the sink, and on
 * failure applies the taxonomy:
 *
 * <ul>
 *   <li>UNAUTHORIZED → refresh token, retry once, else DLQ</li>
 *   <li>PERMANENT / poison → DLQ</li>
 *   <li>RATE_LIMITED (escalated) / TRANSIENT → retry topics then DLQ</li>
 * </ul>
 */
@Service
public class HydrationService {

    private static final Logger log = LoggerFactory.getLogger(HydrationService.class);

    private final WebexClient webex;
    private final RetryAfterLimiter limiter;
    private final TokenProvider tokens;
    private final Sink sink;
    private final RetryRouter router;
    private final ObjectMapper mapper;
    private final Counter hydrated;
    private final Counter failed;

    public HydrationService(WebexClient webex, RetryAfterLimiter limiter, TokenProvider tokens,
                            Sink sink, RetryRouter router, ObjectMapper mapper, MeterRegistry metrics) {
        this.webex = webex;
        this.limiter = limiter;
        this.tokens = tokens;
        this.sink = sink;
        this.router = router;
        this.mapper = mapper;
        this.hydrated = Counter.builder("sluice.hydration.ok").register(metrics);
        this.failed = Counter.builder("sluice.hydration.failed").register(metrics);
    }

    public void process(String origTopic, String key, String payload, int attempt) {
        JsonNode n;
        try {
            n = mapper.readTree(payload);
        } catch (Exception e) {
            router.toDlq(origTopic, key, payload, "poison: unparseable payload");
            return;
        }

        // Meraki events are self-contained (custom payload templates) — no callback.
        if (origTopic.startsWith("meraki.")) {
            String alertId = n.path("alertId").asText(null);
            if (alertId == null || alertId.isBlank()) {
                router.toDlq(origTopic, key, payload, "poison: missing alertId");
                return;
            }
            sink.write(origTopic, "meraki", alertId, n.path("alertType").asText(null), payload);
            hydrated.increment();
            return;
        }

        String resource = n.path("resource").asText(null);
        String event = n.path("event").asText(null);
        String id = n.path("data").path("id").asText(null);
        if (id == null || id.isBlank()) {
            router.toDlq(origTopic, key, payload, "poison: missing data.id");
            return;
        }

        try {
            String body = limiter.execute(() -> webex.fetchResource(resource, id));
            sink.write(origTopic, resource, id, event, body);
            hydrated.increment();
        } catch (WebexCallException e) {
            failed.increment();
            switch (e.kind()) {
                case UNAUTHORIZED -> handleUnauthorized(origTopic, key, payload, resource, event, id);
                case PERMANENT -> router.toDlq(origTopic, key, payload, "permanent: " + e.getMessage());
                case RATE_LIMITED, TRANSIENT -> router.routeRetry(origTopic, key, payload, attempt, e.getMessage());
            }
        }
    }

    private void handleUnauthorized(String origTopic, String key, String payload,
                                    String resource, String event, String id) {
        if (!tokens.refresh()) {
            router.toDlq(origTopic, key, payload, "unauthorized: token refresh unavailable");
            return;
        }
        try {
            String body = webex.fetchResource(resource, id);  // one retry with the fresh token
            sink.write(origTopic, resource, id, event, body);
            hydrated.increment();
        } catch (WebexCallException retryError) {
            router.toDlq(origTopic, key, payload, "unauthorized-after-refresh: " + retryError.getMessage());
        }
    }
}
