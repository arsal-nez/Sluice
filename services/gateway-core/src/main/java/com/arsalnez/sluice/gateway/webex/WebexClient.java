package com.arsalnez.sluice.gateway.webex;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;

/**
 * Calls Webex back to hydrate the full resource (FR5). Wrapped in a resilience4j
 * circuit breaker so a Webex outage trips open and fails fast (transient) instead of
 * hammering a dead dependency. HTTP status is mapped to a {@link WebexCallException.Kind}.
 */
@Component
public class WebexClient {

    private static final Logger log = LoggerFactory.getLogger(WebexClient.class);

    /** resource name -> GET path template. */
    private static final Map<String, String> PATHS = Map.of(
            "messages", "/messages/{id}",
            "memberships", "/memberships/{id}",
            "rooms", "/rooms/{id}",
            "attachmentactions", "/attachment/actions/{id}");

    private final RestClient http;
    private final TokenProvider tokens;
    private final CircuitBreaker breaker;
    private final Counter rateLimited;

    public WebexClient(SluiceProperties props, RestClient.Builder builder,
                       TokenProvider tokens, MeterRegistry metrics) {
        this.http = builder.baseUrl(props.getWebex().getApiBase()).build();
        this.tokens = tokens;
        this.rateLimited = Counter.builder("sluice.webex.rate_limited").register(metrics);
        this.breaker = CircuitBreaker.of("webex", CircuitBreakerConfig.custom()
                .slidingWindowSize(20)
                .failureRateThreshold(60)
                .waitDurationInOpenState(Duration.ofSeconds(10))
                .recordException(WebexClient::isCircuitFailure)
                .build());
    }

    /**
     * @return the hydrated resource JSON, or {@code null} if no hydrator exists for
     *         this resource (treated as a successful no-op by the caller).
     */
    public String fetchResource(String resource, String id) {
        String path = PATHS.get(resource == null ? "" : resource.toLowerCase(Locale.ROOT));
        if (path == null) {
            return null;
        }
        try {
            return breaker.executeSupplier(() -> doGet(path, id));
        } catch (CallNotPermittedException e) {
            throw new WebexCallException(WebexCallException.Kind.TRANSIENT, "circuit open for webex");
        }
    }

    private String doGet(String path, String id) {
        return http.get()
                .uri(path, id)
                .header("Authorization", "Bearer " + tokens.current())
                .exchange((request, response) -> {
                    int code = response.getStatusCode().value();
                    if (code == 200) {
                        return new String(response.getBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                    }
                    if (code == 429) {
                        rateLimited.increment();
                        long retryAfter = parseRetryAfter(response.getHeaders().getFirst("Retry-After"));
                        throw new WebexCallException(WebexCallException.Kind.RATE_LIMITED,
                                "429 from webex", retryAfter);
                    }
                    if (code == 401) {
                        throw new WebexCallException(WebexCallException.Kind.UNAUTHORIZED, "401 from webex");
                    }
                    if (code >= 500) {
                        throw new WebexCallException(WebexCallException.Kind.TRANSIENT, code + " from webex");
                    }
                    throw new WebexCallException(WebexCallException.Kind.PERMANENT, code + " from webex");
                });
    }

    /** Retry-After is seconds or an HTTP-date; we accept seconds and default sensibly. */
    static long parseRetryAfter(String header) {
        if (header == null || header.isBlank()) {
            return 5;
        }
        try {
            return Math.max(1, Long.parseLong(header.trim()));
        } catch (NumberFormatException e) {
            return 5; // HTTP-date form not parsed here; a small default keeps us moving
        }
    }

    /** A 429 is expected backpressure, not a circuit failure; everything else transient-ish counts. */
    private static boolean isCircuitFailure(Throwable t) {
        if (t instanceof WebexCallException w) {
            return w.kind() == WebexCallException.Kind.TRANSIENT;
        }
        return true;
    }
}
