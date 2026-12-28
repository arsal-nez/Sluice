package com.arsalnez.sluice.gateway.outbox;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import com.arsalnez.sluice.gateway.kafka.KafkaTopicProvisioner;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Transactional-outbox relay (FR4). Polls committed, unsent outbox rows and
 * publishes them to Kafka exactly once per row, keyed by {@code partition_key}
 * ({@code data.id}) so one resource stays on one partition (ordering).
 *
 * <p>Rows are claimed with {@code FOR UPDATE SKIP LOCKED} so multiple gateway
 * instances can run the relay concurrently without double-processing. If a publish
 * fails the transaction rolls back and the batch is retried on the next poll; the
 * idempotent Kafka producer plus downstream idempotency make an occasional
 * re-publish harmless.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final NamedParameterJdbcTemplate jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final KafkaTopicProvisioner topics;
    private final SluiceProperties props;
    private final Counter published;

    public OutboxRelay(NamedParameterJdbcTemplate jdbc,
                       KafkaTemplate<String, String> kafka,
                       KafkaTopicProvisioner topics,
                       SluiceProperties props,
                       MeterRegistry metrics) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.topics = topics;
        this.props = props;
        this.published = Counter.builder("sluice.outbox.published").register(metrics);
    }

    @Scheduled(fixedDelayString = "${sluice.outbox.poll-interval-ms:500}")
    @Transactional
    public void publishBatch() {
        var params = new MapSqlParameterSource().addValue("lim", props.getOutbox().getBatchSize());
        List<Row> rows = jdbc.query("""
                SELECT id, topic, partition_key, payload::text AS payload
                FROM outbox
                WHERE sent_at IS NULL
                ORDER BY id
                LIMIT :lim
                FOR UPDATE SKIP LOCKED
                """, params, (rs, i) -> new Row(
                    rs.getLong("id"),
                    rs.getString("topic"),
                    rs.getString("partition_key"),
                    rs.getString("payload")));

        if (rows.isEmpty()) {
            return;
        }

        for (Row row : rows) {
            topics.ensureTopic(row.topic());
            try {
                kafka.send(row.topic(), row.partitionKey(), row.payload()).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted publishing outbox row " + row.id(), e);
            } catch (Exception e) {
                throw new IllegalStateException("Failed to publish outbox row " + row.id(), e);
            }
            jdbc.update("UPDATE outbox SET sent_at = now() WHERE id = :id",
                    new MapSqlParameterSource("id", row.id()));
            published.increment();
        }
        log.debug("Relay published {} outbox row(s)", rows.size());
    }

    private record Row(long id, String topic, String partitionKey, String payload) {}
}
