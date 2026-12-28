package com.arsalnez.sluice.gateway.subscription;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public class SubscriptionRepository {

    private final NamedParameterJdbcTemplate jdbc;

    private static final RowMapper<Subscription> MAPPER = (rs, i) -> new Subscription(
            rs.getString("id"),
            rs.getString("tenant"),
            rs.getString("source"),
            rs.getString("resource"),
            rs.getString("event"),
            rs.getString("filter"),
            rs.getString("target_url"),
            rs.getString("status"),
            rs.getObject("created_at", OffsetDateTime.class));

    public SubscriptionRepository(NamedParameterJdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(Subscription s) {
        var p = new MapSqlParameterSource()
                .addValue("id", s.id())
                .addValue("tenant", s.tenant())
                .addValue("source", s.source())
                .addValue("resource", s.resource())
                .addValue("event", s.event())
                .addValue("filter", s.filter())
                .addValue("targetUrl", s.targetUrl())
                .addValue("status", s.status());
        jdbc.update("""
                INSERT INTO subscription (id, tenant, source, resource, event, filter, target_url, status)
                VALUES (:id, :tenant, :source, :resource, :event, :filter, :targetUrl, :status)
                """, p);
    }

    public List<Subscription> findByTenant(String tenant) {
        return jdbc.query("SELECT * FROM subscription WHERE tenant = :tenant ORDER BY created_at",
                new MapSqlParameterSource("tenant", tenant), MAPPER);
    }

    public Optional<Subscription> findById(String id) {
        return jdbc.query("SELECT * FROM subscription WHERE id = :id",
                new MapSqlParameterSource("id", id), MAPPER).stream().findFirst();
    }

    public void delete(String id) {
        jdbc.update("DELETE FROM subscription WHERE id = :id", new MapSqlParameterSource("id", id));
    }
}
