package com.arsalnez.sluice.gateway.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/**
 * The simplest sample consumer (FR9 is extended with polyglot consumers later):
 * subscribes to all main per-resource topics by pattern and logs each event.
 * Resource hydration (calling Webex back) is added in the resilience milestone.
 *
 * <p>The pattern matches {@code webex.messages}, {@code meraki.alerts}, etc. but
 * NOT the {@code *.retry.*} / {@code *.DLQ} topics (those have extra dotted segments).
 */
@Component
public class MessageLogConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageLogConsumer.class);

    private final ObjectMapper mapper;

    public MessageLogConsumer(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @KafkaListener(
            topicPattern = "${sluice.consumer.topic-pattern:(webex|meraki)\\.[a-z0-9_]+}",
            groupId = "gateway-core-logger")
    public void onEvent(String payload,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        try {
            JsonNode n = mapper.readTree(payload);
            log.info("consumed topic={} key={} resource={} event={} resourceId={}",
                    topic, key,
                    n.path("resource").asText(null),
                    n.path("event").asText(null),
                    n.path("data").path("id").asText(null));
        } catch (Exception e) {
            log.warn("consumed topic={} key={} (unparseable payload: {})", topic, key, e.getMessage());
        }
    }
}
