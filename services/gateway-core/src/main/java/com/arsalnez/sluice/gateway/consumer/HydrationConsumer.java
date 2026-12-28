package com.arsalnez.sluice.gateway.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads main per-resource topics and hydrates each event (FR5). A main-topic record
 * has had zero retries, so it enters the pipeline at attempt 0.
 */
@Component
public class HydrationConsumer {

    private final HydrationService hydration;

    public HydrationConsumer(HydrationService hydration) {
        this.hydration = hydration;
    }

    @KafkaListener(
            topicPattern = "${sluice.hydration.topic-pattern:(webex|meraki)\\.[a-z0-9_]+}",
            groupId = "gateway-core-hydration")
    public void onMain(ConsumerRecord<String, String> rec) {
        hydration.process(rec.topic(), rec.key(), rec.value(), 0);
    }
}
