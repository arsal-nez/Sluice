package com.arsalnez.sluice.gateway;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end reliability-core proof against real Kafka + Postgres (Testcontainers):
 * a webhook delivered 3× produces exactly ONE ledger row, ONE outbox row, and ONE
 * Kafka record — zero duplicate side-effects (PRD success metric + FR3/FR4).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class IngestDedupeIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("gateway");

    // Confluent's KRaft container (cp-kafka 7.8.0) — the apache/kafka image's StorageTool
    // rejects the advertised.listeners 0.0.0.0 that Testcontainers passes at format time.
    // cp-kafka > 7.8.0 regresses (testcontainers-java#10093), so pin 7.8.0.
    @Container
    static final org.testcontainers.kafka.ConfluentKafkaContainer KAFKA =
            new org.testcontainers.kafka.ConfluentKafkaContainer(
                    DockerImageName.parse("confluentinc/cp-kafka:7.8.0"));

    private static final String TENANT = "dev";
    private static final String SECRET = "dedupe-it-secret";
    private static final String BODY =
            "{\"id\":\"wh-dedupe\",\"resource\":\"messages\",\"event\":\"created\","
            + "\"created\":\"2026-12-28T11:22:33.000Z\",\"data\":{\"id\":\"msg-dup-1\"}}";
    private static final String SIG_SHA256 =
            "f177281bd8637948a93c3146ec1fd500af4e020236959527f719210efaeba177";

    private static final String MERAKI_SECRET = "meraki-it-secret";

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("sluice.master-key", () -> "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=");
        r.add("sluice.bootstrap-tenant", () -> TENANT);
        r.add("sluice.webex.webhook-secret", () -> SECRET);
        r.add("sluice.meraki.webhook-secret", () -> MERAKI_SECRET);
        r.add("sluice.outbox.poll-interval-ms", () -> "200");
    }

    @Autowired TestRestTemplate rest;
    @Autowired JdbcTemplate jdbc;

    @Test
    void threeDuplicateDeliveriesProduceExactlyOneEvent() {
        HttpHeaders headers = new HttpHeaders();
        headers.add("Content-Type", "application/json");
        headers.add("X-Webex-Signature", SIG_SHA256);
        HttpEntity<String> req = new HttpEntity<>(BODY, headers);

        for (int i = 0; i < 3; i++) {
            ResponseEntity<Void> res =
                    rest.postForEntity("/ingest/webex/" + TENANT, req, Void.class);
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED); // 202 every time
        }

        // Exactly one ledger row and one outbox row despite three deliveries.
        Integer ledger = jdbc.queryForObject(
                "SELECT count(*) FROM processed_event WHERE resource_id = 'msg-dup-1'", Integer.class);
        Integer outbox = jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE partition_key = 'msg-dup-1'", Integer.class);
        assertThat(ledger).isEqualTo(1);
        assertThat(outbox).isEqualTo(1);

        // The relay eventually publishes it, and only once.
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Integer sent = jdbc.queryForObject(
                    "SELECT count(*) FROM outbox WHERE partition_key = 'msg-dup-1' AND sent_at IS NOT NULL",
                    Integer.class);
            assertThat(sent).isEqualTo(1);
        });

        List<ConsumerRecord<String, String>> records = drain("webex.messages");
        assertThat(records).hasSize(1);
        assertThat(records.get(0).key()).isEqualTo("msg-dup-1");
    }

    @Test
    void invalidSignatureIsRejectedAndNothingEnqueued() {
        String body = "{\"id\":\"wh-reject\",\"resource\":\"messages\",\"event\":\"created\","
                + "\"created\":\"2026-12-28T12:00:00.000Z\",\"data\":{\"id\":\"msg-reject-1\"}}";
        HttpHeaders headers = new HttpHeaders();
        headers.add("Content-Type", "application/json");
        headers.add("X-Webex-Signature", "00".repeat(32)); // wrong signature
        HttpEntity<String> req = new HttpEntity<>(body, headers);

        ResponseEntity<Void> res = rest.postForEntity("/ingest/webex/" + TENANT, req, Void.class);
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED); // 401

        Integer outbox = jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE partition_key = 'msg-reject-1'", Integer.class);
        assertThat(outbox).isZero(); // nothing enqueued for a rejected delivery
    }

    @Test
    void merakiThreeDuplicatesProduceOneEventAndRedactSecret() {
        String body = "{\"sharedSecret\":\"" + MERAKI_SECRET + "\",\"alertId\":\"alert-xyz\","
                + "\"alertType\":\"Motion detected\",\"occurredAt\":\"2026-12-28T11:00:00Z\","
                + "\"organizationId\":\"O-1\"}";
        HttpHeaders headers = new HttpHeaders();
        headers.add("Content-Type", "application/json");
        HttpEntity<String> req = new HttpEntity<>(body, headers);

        for (int i = 0; i < 3; i++) {
            ResponseEntity<Void> res = rest.postForEntity("/ingest/meraki/" + TENANT, req, Void.class);
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        }

        Integer ledger = jdbc.queryForObject(
                "SELECT count(*) FROM processed_event WHERE resource_id = 'alert-xyz'", Integer.class);
        assertThat(ledger).isEqualTo(1);

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Integer sent = jdbc.queryForObject(
                    "SELECT count(*) FROM outbox WHERE partition_key = 'alert-xyz' AND sent_at IS NOT NULL",
                    Integer.class);
            assertThat(sent).isEqualTo(1);
        });

        List<ConsumerRecord<String, String>> records = drain("meraki.alerts");
        assertThat(records).hasSize(1);
        assertThat(records.get(0).key()).isEqualTo("alert-xyz");
        // The shared secret must be redacted before storage/publish.
        assertThat(records.get(0).value()).doesNotContain(MERAKI_SECRET);
    }

    @Test
    void merakiWrongSharedSecretIsRejected() {
        String body = "{\"sharedSecret\":\"wrong\",\"alertId\":\"alert-bad\",\"alertType\":\"x\"}";
        HttpHeaders headers = new HttpHeaders();
        headers.add("Content-Type", "application/json");
        ResponseEntity<Void> res = rest.postForEntity("/ingest/meraki/" + TENANT,
                new HttpEntity<>(body, headers), Void.class);
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        Integer outbox = jdbc.queryForObject(
                "SELECT count(*) FROM outbox WHERE partition_key = 'alert-bad'", Integer.class);
        assertThat(outbox).isZero();
    }

    private List<ConsumerRecord<String, String>> drain(String topic) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "it-drain-" + System.nanoTime());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            c.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 15_000;
            java.util.ArrayList<ConsumerRecord<String, String>> out = new java.util.ArrayList<>();
            while (System.currentTimeMillis() < deadline && out.isEmpty()) {
                c.poll(Duration.ofMillis(500)).forEach(out::add);
            }
            return out;
        }
    }
}
