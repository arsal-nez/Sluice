package com.arsalnez.sluice.gateway.replay;

import java.time.OffsetDateTime;

/** Mutable status record for an in-flight or completed replay job. */
public class ReplayJob {

    public enum Status { RUNNING, DONE, FAILED }

    private final String id;
    private final String tenant;
    private final String topic;
    private volatile Status status = Status.RUNNING;
    private volatile long replayed = 0;
    private volatile String message = "";
    private final OffsetDateTime startedAt = OffsetDateTime.now();
    private volatile OffsetDateTime finishedAt;

    public ReplayJob(String id, String tenant, String topic) {
        this.id = id;
        this.tenant = tenant;
        this.topic = topic;
    }

    public String getId() { return id; }
    public String getTenant() { return tenant; }
    public String getTopic() { return topic; }
    public Status getStatus() { return status; }
    public long getReplayed() { return replayed; }
    public String getMessage() { return message; }
    public OffsetDateTime getStartedAt() { return startedAt; }
    public OffsetDateTime getFinishedAt() { return finishedAt; }

    void incr() { this.replayed++; }
    void complete() { this.status = Status.DONE; this.finishedAt = OffsetDateTime.now(); }
    void fail(String msg) { this.status = Status.FAILED; this.message = msg; this.finishedAt = OffsetDateTime.now(); }
}
