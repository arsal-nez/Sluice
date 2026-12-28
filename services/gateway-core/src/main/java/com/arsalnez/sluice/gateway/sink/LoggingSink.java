package com.arsalnez.sluice.gateway.sink;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/** Default sink: logs the hydrated resource. Swap for a DB/HTTP sink downstream. */
@Component
public class LoggingSink implements Sink {

    private static final Logger log = LoggerFactory.getLogger(LoggingSink.class);
    private final Counter written;

    public LoggingSink(MeterRegistry metrics) {
        this.written = Counter.builder("sluice.sink.written").register(metrics);
    }

    @Override
    public void write(String topic, String resource, String resourceId, String event, String hydratedJson) {
        int size = hydratedJson == null ? 0 : hydratedJson.length();
        log.info("sink write topic={} resource={} event={} resourceId={} hydratedBytes={}",
                topic, resource, event, resourceId, size);
        written.increment();
    }
}
