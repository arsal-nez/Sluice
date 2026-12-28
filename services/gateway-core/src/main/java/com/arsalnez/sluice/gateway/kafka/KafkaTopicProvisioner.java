package com.arsalnez.sluice.gateway.kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;

/**
 * Creates per-resource topics on demand (auto-create is disabled on the broker so
 * a typo cannot silently spawn a topic). Each topic is attempted once per process.
 */
@Component
public class KafkaTopicProvisioner {

    private static final Logger log = LoggerFactory.getLogger(KafkaTopicProvisioner.class);
    private static final int PARTITIONS = 3;     // scale consumers up to this
    private static final short REPLICATION = 1;  // single-broker local dev

    private final KafkaAdmin kafkaAdmin;
    private final Set<String> ensured = ConcurrentHashMap.newKeySet();

    public KafkaTopicProvisioner(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    public void ensureTopic(String name) {
        if (!ensured.add(name)) {
            return; // already created/attempted this process
        }
        try (AdminClient admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            admin.createTopics(List.of(new NewTopic(name, PARTITIONS, REPLICATION))).all().get();
            log.info("Created Kafka topic '{}'", name);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                return; // fine — someone else created it
            }
            ensured.remove(name);
            throw new IllegalStateException("Failed to create topic " + name, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            ensured.remove(name);
            throw new IllegalStateException("Interrupted creating topic " + name, e);
        }
    }
}
