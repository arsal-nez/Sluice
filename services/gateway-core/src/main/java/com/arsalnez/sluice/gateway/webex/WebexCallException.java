package com.arsalnez.sluice.gateway.webex;

/**
 * Classifies a failed Webex callback so the consumer can decide how to react:
 * sleep + retry (rate limited), refresh + retry (unauthorized), retry-topic
 * (transient) or dead-letter (permanent).
 */
public class WebexCallException extends RuntimeException {

    public enum Kind {
        RATE_LIMITED,   // HTTP 429 — honour Retry-After
        UNAUTHORIZED,   // HTTP 401 — refresh token, retry once
        TRANSIENT,      // 5xx / timeout / circuit open — retry topics then DLQ
        PERMANENT       // other 4xx / malformed — straight to DLQ
    }

    private final Kind kind;
    private final long retryAfterSeconds;

    public WebexCallException(Kind kind, String message) {
        this(kind, message, 0);
    }

    public WebexCallException(Kind kind, String message, long retryAfterSeconds) {
        super(message);
        this.kind = kind;
        this.retryAfterSeconds = retryAfterSeconds;
    }

    public Kind kind() { return kind; }
    public long retryAfterSeconds() { return retryAfterSeconds; }
}
