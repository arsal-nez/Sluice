package com.arsalnez.sluice.gateway.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Observes dead-lettered records for visibility (the triage agent reads the DLQ later).
 * It does not re-process — a DLQ record stays until a human/agent replays it.
 */
@Component
public class DlqConsumer {

    private static final Logger log = LoggerFactory.getLogger(DlqConsumer.class);

    @KafkaListener(
            topicPattern = "${sluice.dlq.topic-pattern:(webex|meraki)\\.[a-z0-9_]+\\.DLQ}",
            groupId = "gateway-core-dlq-observer")
    public void onDlq(ConsumerRecord<String, String> rec) {
        String reason = header(rec, RetryHeaders.REASON);
        String origTopic = header(rec, RetryHeaders.ORIG_TOPIC);
        log.warn("DLQ event topic={} key={} origTopic={} reason={}", rec.topic(), rec.key(), origTopic, reason);
    }

    private static String header(ConsumerRecord<String, String> rec, String name) {
        Header h = rec.headers().lastHeader(name);
        return (h == null) ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
