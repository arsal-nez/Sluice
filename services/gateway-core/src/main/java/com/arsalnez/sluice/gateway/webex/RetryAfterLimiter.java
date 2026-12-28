package com.arsalnez.sluice.gateway.webex;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;

/**
 * Executes a Webex call and, on HTTP 429, sleeps for the {@code Retry-After} value
 * then retries (FR5 / Design "Rate limits"). A shared "not before" gate makes other
 * threads back off too after a 429, so the whole limiter respects the window rather
 * than each thread hammering independently.
 *
 * <p>Webex can return very large Retry-After values (up to 3600s). To avoid pinning a
 * Kafka partition for an hour, only <em>short</em> waits are served inline; a long or
 * exhausted wait is thrown back as {@code RATE_LIMITED} so the consumer can requeue it
 * onto a retry topic (which has its own delayed redelivery).
 */
@Component
public class RetryAfterLimiter {

    private static final Logger log = LoggerFactory.getLogger(RetryAfterLimiter.class);

    private static final int MAX_INLINE_ATTEMPTS = 3;
    private static final long MAX_INLINE_WAIT_SECONDS = 10;

    private volatile long notBeforeEpochMs = 0;

    public <T> T execute(Supplier<T> call) {
        for (int attempt = 1; ; attempt++) {
            awaitGate();
            try {
                return call.get();
            } catch (WebexCallException e) {
                if (e.kind() != WebexCallException.Kind.RATE_LIMITED) {
                    throw e;
                }
                long waitSec = e.retryAfterSeconds();
                if (attempt >= MAX_INLINE_ATTEMPTS || waitSec > MAX_INLINE_WAIT_SECONDS) {
                    // Escalate: let the consumer route to a retry topic.
                    throw e;
                }
                long until = System.currentTimeMillis() + waitSec * 1000;
                notBeforeEpochMs = Math.max(notBeforeEpochMs, until); // back off other threads too
                log.info("429 from Webex; sleeping {}s then retrying (attempt {})", waitSec, attempt);
                sleep(waitSec * 1000);
            }
        }
    }

    private void awaitGate() {
        long delta = notBeforeEpochMs - System.currentTimeMillis();
        if (delta > 0) {
            sleep(Math.min(delta, MAX_INLINE_WAIT_SECONDS * 1000));
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WebexCallException(WebexCallException.Kind.TRANSIENT, "interrupted during Retry-After wait");
        }
    }
}
