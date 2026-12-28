package com.arsalnez.sluice.gateway.outbox;

import com.arsalnez.sluice.gateway.ingest.IngestResult;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

/**
 * Writes the idempotency-ledger row and the outbox row in a <strong>single</strong>
 * database transaction (the transactional-outbox pattern, FR4).
 *
 * <p>Dedupe is the ledger's composite primary key: the insert uses
 * {@code ON CONFLICT DO NOTHING}, so a duplicate delivery inserts zero rows and we
 * skip the outbox entirely — the event is never published twice. Using
 * {@code ON CONFLICT} (rather than catching a constraint violation) keeps the
 * transaction alive so the outbox insert can proceed in the same commit.
 */
@Component
public class LedgerWriter {

    private final NamedParameterJdbcTemplate jdbc;

    public LedgerWriter(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public IngestResult writeAndEnqueue(String tenant,
                                        String source,
                                        String webhookId,
                                        String resourceId,
                                        String event,
                                        OffsetDateTime createdAt,
                                        String topic,
                                        String payloadJson) {

        var ledgerParams = new MapSqlParameterSource()
                .addValue("tenant", tenant)
                .addValue("webhookId", webhookId)
                .addValue("resourceId", resourceId)
                .addValue("event", event)
                .addValue("createdAt", createdAt);

        int inserted = jdbc.update("""
                INSERT INTO processed_event (tenant, webhook_id, resource_id, event, created_at)
                VALUES (:tenant, :webhookId, :resourceId, :event, :createdAt)
                ON CONFLICT DO NOTHING
                """, ledgerParams);

        if (inserted == 0) {
            return IngestResult.DUPLICATE;      // duplicate: no outbox row, no publish
        }

        var outboxParams = new MapSqlParameterSource()
                .addValue("tenant", tenant)
                .addValue("topic", topic)
                .addValue("partitionKey", resourceId)
                .addValue("payload", payloadJson)
                .addValue("source", source);

        jdbc.update("""
                INSERT INTO outbox (tenant, topic, partition_key, payload, source)
                VALUES (:tenant, :topic, :partitionKey, CAST(:payload AS jsonb), :source)
                """, outboxParams);

        return IngestResult.ACCEPTED;
    }
}
