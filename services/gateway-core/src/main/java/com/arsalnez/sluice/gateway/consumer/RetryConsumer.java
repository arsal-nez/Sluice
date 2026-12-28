package com.arsalnez.sluice.gateway.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumes the delayed retry topics ({@code *.retry.5s}, {@code *.retry.1m}). A record
 * carries its earliest-reprocess time; the consumer waits out the remaining delay, then
 * re-runs the hydration pipeline with the carried attempt count so the next failure
 * escalates (retry.1m → DLQ).
 *
 * <p>Waiting inline on the listener thread is simple and correct for the demo; the delays
 * are bounded ({@literal <=} 60s) and well under {@code max.poll.interval.ms}.
 */
@Component
public class RetryConsumer {

    private static final Logger log = LoggerFactory.getLogger(RetryConsumer.class);
    private static final long MAX_WAIT_MS = 65_000;

    private final HydrationService hydration;

    public RetryConsumer(HydrationService hydration) {
        this.hydration = hydration;
    }

    @KafkaListener(
            topicPattern = "${sluice.retry.topic-pattern:(webex|meraki)\\.[a-z0-9_]+\\.retry\\.(5s|1m)}",
            groupId = "gateway-core-retry")
    public void onRetry(ConsumerRecord<String, String> rec) {
        long notBefore = headerLong(rec, RetryHeaders.NOT_BEFORE, 0);
        int attempt = (int) headerLong(rec, RetryHeaders.ATTEMPT, 1);
        String origTopic = headerString(rec, RetryHeaders.ORIG_TOPIC, stripRetrySuffix(rec.topic()));

        long wait = notBefore - System.currentTimeMillis();
        if (wait > 0) {
            try {
                Thread.sleep(Math.min(wait, MAX_WAIT_MS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return; // offset not committed (ack-mode record) -> redelivered later
            }
        }
        log.debug("retrying key={} origTopic={} attempt={}", rec.key(), origTopic, attempt);
        hydration.process(origTopic, rec.key(), rec.value(), attempt);
    }

    private static long headerLong(ConsumerRecord<String, String> rec, String name, long def) {
        String v = headerString(rec, name, null);
        if (v == null) return def;
        try {
            return Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static String headerString(ConsumerRecord<String, String> rec, String name, String def) {
        Header h = rec.headers().lastHeader(name);
        return (h == null) ? def : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static String stripRetrySuffix(String topic) {
        return topic.replaceFirst("\\.retry\\.(5s|1m)$", "");
    }
}
