package com.arsalnez.sluice.gateway.consumer;

/** Kafka header names used to carry retry/DLQ metadata between topics. */
public final class RetryHeaders {
    private RetryHeaders() {}

    public static final String ATTEMPT     = "x-sluice-attempt";       // int: retries so far
    public static final String NOT_BEFORE  = "x-sluice-not-before";    // long epoch-ms: earliest reprocess time
    public static final String ORIG_TOPIC  = "x-sluice-orig-topic";    // the main topic this originated from
    public static final String REASON      = "x-sluice-reason";        // failure reason (string)
    public static final String FAILED_AT   = "x-sluice-failed-at";     // long epoch-ms
}
