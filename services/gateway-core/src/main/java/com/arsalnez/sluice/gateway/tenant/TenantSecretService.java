package com.arsalnez.sluice.gateway.tenant;

import com.arsalnez.sluice.gateway.crypto.SecretCipher;
import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Loads and stores per-tenant secrets, decrypting on read and encrypting on write.
 * Results are cached in memory so the hot ack path avoids a DB round-trip per request;
 * writes evict the cache entry.
 */
@Service
public class TenantSecretService {

    private final NamedParameterJdbcTemplate jdbc;
    private final SecretCipher cipher;
    private final ConcurrentHashMap<String, byte[]> cache = new ConcurrentHashMap<>();

    public TenantSecretService(NamedParameterJdbcTemplate jdbc, SecretCipher cipher) {
        this.jdbc = jdbc;
        this.cipher = cipher;
    }

    private static String key(String source, String tenant) {
        return source + '\u0000' + tenant;
    }

    /** The decrypted HMAC / shared secret for a tenant+source, or empty if unknown. */
    public Optional<byte[]> webhookSecret(String source, String tenant) {
        byte[] cached = cache.get(key(source, tenant));
        if (cached != null) {
            return Optional.of(cached);
        }
        var params = new MapSqlParameterSource()
                .addValue("tenant", tenant)
                .addValue("source", source);
        List<byte[]> rows = jdbc.query(
                "SELECT webhook_secret FROM tenant_secret WHERE tenant = :tenant AND source = :source",
                params, (rs, i) -> rs.getBytes("webhook_secret"));
        if (rows.isEmpty()) {
            return Optional.empty();
        }
        byte[] plain = cipher.decrypt(rows.get(0));
        cache.put(key(source, tenant), plain);
        return Optional.of(plain);
    }

    /** Upsert a tenant's webhook secret (encrypted at rest) and evict the cache. */
    public void upsertWebhookSecret(String source, String tenant, String plaintextSecret) {
        byte[] enc = cipher.encrypt(plaintextSecret.getBytes(StandardCharsets.UTF_8));
        var params = new MapSqlParameterSource()
                .addValue("tenant", tenant)
                .addValue("source", source)
                .addValue("secret", enc);
        jdbc.update("""
                INSERT INTO tenant_secret (tenant, source, webhook_secret, updated_at)
                VALUES (:tenant, :source, :secret, now())
                ON CONFLICT (tenant, source)
                DO UPDATE SET webhook_secret = EXCLUDED.webhook_secret, updated_at = now()
                """, params);
        cache.put(key(source, tenant), plaintextSecret.getBytes(StandardCharsets.UTF_8));
    }

    /** Remove a tenant's secret (used when a subscription is deleted). */
    public void delete(String source, String tenant) {
        var params = new MapSqlParameterSource()
                .addValue("tenant", tenant)
                .addValue("source", source);
        jdbc.update("DELETE FROM tenant_secret WHERE tenant = :tenant AND source = :source", params);
        cache.remove(key(source, tenant));
    }
}
