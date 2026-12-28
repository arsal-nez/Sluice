package com.arsalnez.sluice.gateway.ingest;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import com.arsalnez.sluice.gateway.kafka.Topics;
import com.arsalnez.sluice.gateway.outbox.LedgerWriter;
import com.arsalnez.sluice.gateway.tenant.TenantSecretService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.Optional;

/**
 * The ingest business logic: verify the signature over the raw bytes, then parse,
 * validate and persist (ledger + outbox) in one transaction. Never calls Webex.
 */
@Service
public class IngestService {

    private static final Logger log = LoggerFactory.getLogger(IngestService.class);

    private final SignatureVerifier verifier;
    private final TenantSecretService secrets;
    private final LedgerWriter ledger;
    private final ObjectMapper mapper;
    private final SluiceProperties props;

    private final Counter accepted;
    private final Counter duplicates;
    private final Counter invalidSignatures;
    private final Counter badRequests;

    public IngestService(SignatureVerifier verifier,
                         TenantSecretService secrets,
                         LedgerWriter ledger,
                         ObjectMapper mapper,
                         SluiceProperties props,
                         MeterRegistry metrics) {
        this.verifier = verifier;
        this.secrets = secrets;
        this.ledger = ledger;
        this.mapper = mapper;
        this.props = props;
        this.accepted = Counter.builder("sluice.ingest").tag("result", "accepted").register(metrics);
        this.duplicates = Counter.builder("sluice.ingest").tag("result", "duplicate").register(metrics);
        this.invalidSignatures = Counter.builder("sluice.ingest").tag("result", "invalid_signature").register(metrics);
        this.badRequests = Counter.builder("sluice.ingest").tag("result", "bad_request").register(metrics);
    }

    public IngestResult ingestWebex(String tenant, byte[] rawBody, String webexSig, String sparkSig) {
        Optional<byte[]> secret = secrets.webhookSecret("webex", tenant);
        if (secret.isEmpty()) {
            log.warn("No webex secret configured for tenant '{}'; rejecting", tenant);
            return record(IngestResult.INVALID_SIGNATURE);
        }
        if (!verifier.verifyWebex(secret.get(), rawBody, webexSig, sparkSig)) {
            return record(IngestResult.INVALID_SIGNATURE);
        }

        // Signature OK — only now do we parse JSON.
        WebexEnvelope env;
        try {
            env = mapper.readValue(rawBody, WebexEnvelope.class);
        } catch (Exception e) {
            log.warn("Unparseable webex body for tenant '{}': {}", tenant, e.getMessage());
            return record(IngestResult.BAD_REQUEST);
        }

        if (isBlank(env.id()) || isBlank(env.resource()) || isBlank(env.event())
                || isBlank(env.created()) || isBlank(env.resourceId())) {
            log.warn("Missing required fields in webex envelope for tenant '{}'", tenant);
            return record(IngestResult.BAD_REQUEST);
        }

        OffsetDateTime created;
        try {
            created = OffsetDateTime.parse(env.created());
        } catch (Exception e) {
            return record(IngestResult.BAD_REQUEST);
        }

        String topic = Topics.forResource(props.getTopicPrefix(), "webex", env.resource());
        String payload = new String(rawBody, StandardCharsets.UTF_8);

        IngestResult r = ledger.writeAndEnqueue(
                tenant, "webex", env.id(), env.resourceId(), env.event(), created, topic, payload);
        return record(r);
    }

    /**
     * Meraki ingest (Design "Signature verification", Meraki paragraph). The webhook
     * carries a {@code sharedSecret} in the body (not an HMAC header) and a stable
     * {@code alertId}. We compare the secret in constant time and dedupe on {@code alertId}.
     * The {@code sharedSecret} is redacted from the payload before it is stored/published.
     */
    public IngestResult ingestMeraki(String tenant, byte[] rawBody) {
        Optional<byte[]> secret = secrets.webhookSecret("meraki", tenant);
        if (secret.isEmpty()) {
            log.warn("No meraki secret configured for tenant '{}'; rejecting", tenant);
            return record(IngestResult.INVALID_SIGNATURE);
        }

        JsonNode tree;
        try {
            tree = mapper.readTree(rawBody);
        } catch (Exception e) {
            return record(IngestResult.BAD_REQUEST);
        }

        String provided = tree.path("sharedSecret").asText(null);
        String expected = new String(secret.get(), StandardCharsets.UTF_8);
        if (!verifier.constantTimeEquals(expected, provided)) {
            return record(IngestResult.INVALID_SIGNATURE);
        }

        String alertId = tree.path("alertId").asText(null);
        if (isBlank(alertId)) {
            return record(IngestResult.BAD_REQUEST);
        }
        String alertType = tree.path("alertType").asText("alert");

        OffsetDateTime created;
        try {
            String occurredAt = tree.path("occurredAt").asText(null);
            created = (occurredAt == null || occurredAt.isBlank())
                    ? OffsetDateTime.now() : OffsetDateTime.parse(occurredAt);
        } catch (Exception e) {
            created = OffsetDateTime.now();
        }

        // Redact the shared secret so it never lands in Postgres or Kafka.
        if (tree instanceof ObjectNode obj) {
            obj.remove("sharedSecret");
        }
        String payload;
        try {
            payload = mapper.writeValueAsString(tree);
        } catch (Exception e) {
            return record(IngestResult.BAD_REQUEST);
        }

        String topic = Topics.forResource(props.getTopicPrefix(), "meraki", "alerts");
        IngestResult r = ledger.writeAndEnqueue(
                tenant, "meraki", "meraki", alertId, alertType, created, topic, payload);
        return record(r);
    }

    private IngestResult record(IngestResult r) {
        switch (r) {
            case ACCEPTED -> accepted.increment();
            case DUPLICATE -> duplicates.increment();
            case INVALID_SIGNATURE -> invalidSignatures.increment();
            case BAD_REQUEST -> badRequests.increment();
        }
        return r;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
