package com.arsalnez.sluice.gateway.replay;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Replay service (FR8). Re-emits a range of events from Kafka — by offset or by
 * timestamp — to recover a downstream outage. By default it re-publishes to the same
 * topic, so live consumers reprocess the window; idempotency makes that safe.
 */
@Service
public class ReplayService {

    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);

    private final KafkaTemplate<String, String> kafka;
    private final String bootstrap;
    private final ExecutorService executor = Executors.newFixedThreadPool(2);
    private final Map<String, ReplayJob> jobs = new ConcurrentHashMap<>();

    public ReplayService(KafkaTemplate<String, String> kafka,
                         @Value("${spring.kafka.bootstrap-servers}") String bootstrap,
                         MeterRegistry metrics) {
        this.kafka = kafka;
        this.bootstrap = bootstrap;
    }

    public ReplayJob start(String tenant, ReplayRequest req) {
        if (req.topic() == null || req.topic().isBlank()) {
            throw new IllegalArgumentException("topic is required");
        }
        String target = (req.targetTopic() == null || req.targetTopic().isBlank())
                ? req.topic() : req.targetTopic();
        ReplayJob job = new ReplayJob(UUID.randomUUID().toString(), tenant, req.topic());
        jobs.put(job.getId(), job);
        executor.submit(() -> run(job, req, target));
        return job;
    }

    public Optional<ReplayJob> get(String tenant, String jobId) {
        return Optional.ofNullable(jobs.get(jobId)).filter(j -> j.getTenant().equals(tenant));
    }

    private void run(ReplayJob job, ReplayRequest req, String target) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "sluice-replay-" + job.getId());
        p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            List<PartitionInfo> infos = c.partitionsFor(req.topic());
            if (infos == null || infos.isEmpty()) {
                job.fail("topic not found or has no partitions: " + req.topic());
                return;
            }
            List<TopicPartition> tps = new ArrayList<>();
            for (PartitionInfo pi : infos) {
                tps.add(new TopicPartition(req.topic(), pi.partition()));
            }
            c.assign(tps);

            Map<TopicPartition, Long> endOffsets = computeEnds(c, tps, req);
            seekStarts(c, tps, req);

            long emptyPolls = 0;
            while (!done(c, tps, endOffsets) && emptyPolls < 5) {
                ConsumerRecords<String, String> recs = c.poll(Duration.ofMillis(500));
                if (recs.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> r : recs) {
                    Long end = endOffsets.get(new TopicPartition(r.topic(), r.partition()));
                    if (end != null && r.offset() >= end) {
                        continue; // past the requested window on this partition
                    }
                    if (req.fromTimestampMs() != null && r.timestamp() < req.fromTimestampMs()) {
                        continue;
                    }
                    if (req.toTimestampMs() != null && r.timestamp() >= req.toTimestampMs()) {
                        continue;
                    }
                    if (req.key() != null && !req.key().isBlank() && !req.key().equals(r.key())) {
                        continue; // scoped to a single resource key
                    }
                    kafka.send(target, r.key(), r.value());
                    job.incr();
                }
            }
            log.info("replay {} re-emitted {} record(s) from {} to {}",
                    job.getId(), job.getReplayed(), req.topic(), target);
            job.complete();
        } catch (Exception e) {
            log.error("replay {} failed", job.getId(), e);
            job.fail(e.getMessage());
        }
    }

    private Map<TopicPartition, Long> computeEnds(KafkaConsumer<String, String> c,
                                                  List<TopicPartition> tps, ReplayRequest req) {
        if (req.toTimestampMs() != null) {
            Map<TopicPartition, Long> query = new HashMap<>();
            tps.forEach(tp -> query.put(tp, req.toTimestampMs()));
            Map<TopicPartition, Long> ends = new HashMap<>();
            var res = c.offsetsForTimes(query);
            Map<TopicPartition, Long> endOffsets = c.endOffsets(tps);
            tps.forEach(tp -> {
                var ot = res.get(tp);
                ends.put(tp, ot != null ? ot.offset() : endOffsets.get(tp));
            });
            return ends;
        }
        if (req.toOffset() != null) {
            Map<TopicPartition, Long> ends = new HashMap<>();
            tps.forEach(tp -> ends.put(tp, req.toOffset()));
            return ends;
        }
        return c.endOffsets(tps); // snapshot of current end
    }

    private void seekStarts(KafkaConsumer<String, String> c, List<TopicPartition> tps, ReplayRequest req) {
        if (req.fromTimestampMs() != null) {
            Map<TopicPartition, Long> query = new HashMap<>();
            tps.forEach(tp -> query.put(tp, req.fromTimestampMs()));
            var res = c.offsetsForTimes(query);
            Map<TopicPartition, Long> endOffsets = c.endOffsets(tps);
            tps.forEach(tp -> {
                var ot = res.get(tp);
                c.seek(tp, ot != null ? ot.offset() : endOffsets.get(tp));
            });
        } else if (req.fromOffset() != null) {
            tps.forEach(tp -> c.seek(tp, req.fromOffset()));
        } else {
            c.seekToBeginning(tps);
        }
    }

    private boolean done(KafkaConsumer<String, String> c, List<TopicPartition> tps,
                         Map<TopicPartition, Long> ends) {
        for (TopicPartition tp : tps) {
            Long end = ends.get(tp);
            if (end == null) {
                return false;
            }
            if (c.position(tp) < end) {
                return false;
            }
        }
        return true;
    }
}
