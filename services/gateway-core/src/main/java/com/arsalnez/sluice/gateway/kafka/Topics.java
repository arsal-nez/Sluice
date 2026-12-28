package com.arsalnez.sluice.gateway.kafka;

import java.util.Locale;

/** Topic naming: {@code <prefix><source>.<resource>}, e.g. {@code webex.messages}. */
public final class Topics {

    private Topics() {}

    public static String forResource(String prefix, String source, String resource) {
        String r = (resource == null || resource.isBlank()) ? "unknown" : resource.trim().toLowerCase(Locale.ROOT);
        // Keep topic names Kafka-safe.
        r = r.replaceAll("[^a-z0-9._-]", "_");
        String base = source + "." + r;
        return (prefix == null || prefix.isBlank()) ? base : prefix + base;
    }

    public static String retry5s(String topic) { return topic + ".retry.5s"; }
    public static String retry1m(String topic) { return topic + ".retry.1m"; }
    public static String dlq(String topic)     { return topic + ".DLQ"; }
}
