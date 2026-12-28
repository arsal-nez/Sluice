package com.arsalnez.sluice.gateway.consumer;

import com.arsalnez.sluice.gateway.kafka.KafkaTopicProvisioner;
import com.arsalnez.sluice.gateway.kafka.Topics;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Routes a failed record onward: transient failures walk {@code .retry.5s → .retry.1m}
 * with backoff, then to {@code .DLQ}; permanent failures go straight to {@code .DLQ}
 * (FR6). The original topic, attempt count, not-before time and reason travel as headers
 * so a poison message never blocks the main partition.
 */
@Component
public class RetryRouter {

    private static final Logger log = LoggerFactory.getLogger(RetryRouter.class);

    private final KafkaTemplate<String, String> kafka;
    private final KafkaTopicProvisioner topics;
    private final Counter retried;
    private final Counter deadLettered;
    private final AtomicLong dlqDepth = new AtomicLong();

    public RetryRouter(KafkaTemplate<String, String> kafka, KafkaTopicProvisioner topics, MeterRegistry metrics) {
        this.kafka = kafka;
        this.topics = topics;
        this.retried = Counter.builder("sluice.retry.routed").register(metrics);
        this.deadLettered = Counter.builder("sluice.dlq.routed").register(metrics);
        metrics.gauge("sluice.dlq.depth", dlqDepth);
    }

    /** Route a transient failure to the next retry stage, or DLQ once stages are exhausted. */
    public void routeRetry(String origTopic, String key, String payload, int attempt, String reason) {
        String target;
        long delayMs;
        if (attempt <= 0) {
            target = Topics.retry5s(origTopic);
            delayMs = 5_000;
        } else if (attempt == 1) {
            target = Topics.retry1m(origTopic);
            delayMs = 60_000;
        } else {
            toDlq(origTopic, key, payload, "max-retries: " + reason);
            return;
        }
        long notBefore = System.currentTimeMillis() + delayMs;
        topics.ensureTopic(target);
        var headers = new RecordHeaders()
                .add(RetryHeaders.ATTEMPT, Integer.toString(attempt + 1).getBytes(StandardCharsets.UTF_8))
                .add(RetryHeaders.NOT_BEFORE, Long.toString(notBefore).getBytes(StandardCharsets.UTF_8))
                .add(RetryHeaders.ORIG_TOPIC, origTopic.getBytes(StandardCharsets.UTF_8))
                .add(RetryHeaders.REASON, safe(reason).getBytes(StandardCharsets.UTF_8));
        kafka.send(new ProducerRecord<>(target, null, null, key, payload, headers));
        retried.increment();
        log.info("routed to {} (attempt {} -> {}) key={} reason={}", target, attempt, attempt + 1, key, reason);
    }

    /** Dead-letter a record with its failure reason and original topic preserved. */
    public void toDlq(String origTopic, String key, String payload, String reason) {
        String target = Topics.dlq(origTopic);
        topics.ensureTopic(target);
        var headers = new RecordHeaders()
                .add(RetryHeaders.ORIG_TOPIC, origTopic.getBytes(StandardCharsets.UTF_8))
                .add(RetryHeaders.REASON, safe(reason).getBytes(StandardCharsets.UTF_8))
                .add(RetryHeaders.FAILED_AT, Long.toString(System.currentTimeMillis()).getBytes(StandardCharsets.UTF_8));
        kafka.send(new ProducerRecord<>(target, null, null, key, payload, headers));
        deadLettered.increment();
        dlqDepth.incrementAndGet();
        log.warn("dead-lettered to {} key={} reason={}", target, key, reason);
    }

    private static String safe(String s) {
        if (s == null) return "";
        return s.length() > 500 ? s.substring(0, 500) : s;
    }
}
