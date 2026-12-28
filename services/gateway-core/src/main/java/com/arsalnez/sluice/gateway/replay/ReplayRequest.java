package com.arsalnez.sluice.gateway.replay;

import jakarta.validation.constraints.NotBlank;

import java.time.Instant;
import java.time.OffsetDateTime;

/**
 * Replay request. Provide an offset range OR a timestamp range (ISO-8601). If neither
 * start is given, replay from the beginning; if neither end, to the current end.
 */
public record ReplayRequest(
        @NotBlank String topic,
        Long fromOffset,
        Long toOffset,
        String fromTimestamp,
        String toTimestamp,
        String targetTopic) {

    public Long fromTimestampMs() { return parse(fromTimestamp); }
    public Long toTimestampMs() { return parse(toTimestamp); }

    private static Long parse(String s) {
        if (s == null || s.isBlank()) {
            return null;
        }
        try {
            return OffsetDateTime.parse(s).toInstant().toEpochMilli();
        } catch (Exception e) {
            try {
                return Instant.parse(s).toEpochMilli();
            } catch (Exception e2) {
                throw new IllegalArgumentException("invalid timestamp (use ISO-8601): " + s);
            }
        }
    }
}
