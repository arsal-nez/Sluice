package com.arsalnez.sluice.gateway.ingest;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.TimeUnit;

/**
 * Ingest edge (FR1). Reads the raw body as {@code byte[]} so no JSON parser touches
 * the bytes before the HMAC is verified, returns 202 fast, and never calls Webex inline.
 */
@RestController
public class IngestController {

    private static final byte[] EMPTY = new byte[0];

    private final IngestService ingest;
    private final Timer ackTimer;

    public IngestController(IngestService ingest, MeterRegistry metrics) {
        this.ingest = ingest;
        this.ackTimer = Timer.builder("sluice.ingest.ack.latency")
                .description("Webhook ack latency (verify + dedupe + outbox write)")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(metrics);
    }

    @PostMapping(path = "/ingest/webex/{tenant}")
    public ResponseEntity<Void> ingestWebex(@PathVariable String tenant,
                                            @RequestBody(required = false) byte[] body,
                                            HttpServletRequest request) {
        long start = System.nanoTime();
        try {
            byte[] raw = (body == null) ? EMPTY : body;
            String webexSig = request.getHeader("X-Webex-Signature");   // case-insensitive
            String sparkSig = request.getHeader("X-Spark-Signature");
            return toResponse(ingest.ingestWebex(tenant, raw, webexSig, sparkSig));
        } finally {
            ackTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    /** Meraki: the shared secret is in the body, dedupe is on alertId (Design tab). */
    @PostMapping(path = "/ingest/meraki/{tenant}")
    public ResponseEntity<Void> ingestMeraki(@PathVariable String tenant,
                                             @RequestBody(required = false) byte[] body) {
        long start = System.nanoTime();
        try {
            byte[] raw = (body == null) ? EMPTY : body;
            return toResponse(ingest.ingestMeraki(tenant, raw));
        } finally {
            ackTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private static ResponseEntity<Void> toResponse(IngestResult result) {
        return switch (result) {
            case ACCEPTED, DUPLICATE -> ResponseEntity.status(HttpStatus.ACCEPTED).build();
            case INVALID_SIGNATURE   -> ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
            case BAD_REQUEST         -> ResponseEntity.badRequest().build();
        };
    }
}
