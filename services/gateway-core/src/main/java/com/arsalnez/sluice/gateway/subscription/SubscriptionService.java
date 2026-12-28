package com.arsalnez.sluice.gateway.subscription;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import com.arsalnez.sluice.gateway.tenant.TenantSecretService;
import com.arsalnez.sluice.gateway.web.ResourceNotFoundException;
import com.arsalnez.sluice.gateway.webex.WebexWebhookApi;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.OffsetDateTime;
import java.util.HexFormat;
import java.util.List;

/**
 * Self-service subscription management (FR7). Creating a subscription provisions a
 * Webex webhook pointing at this gateway, reusing (or generating) the tenant's HMAC
 * secret so deliveries verify. Developers never touch the Webex API directly.
 */
@Service
public class SubscriptionService {

    private static final SecureRandom RNG = new SecureRandom();

    private final WebexWebhookApi webex;
    private final TenantSecretService secrets;
    private final SubscriptionRepository repo;
    private final SluiceProperties props;

    public SubscriptionService(WebexWebhookApi webex, TenantSecretService secrets,
                               SubscriptionRepository repo, SluiceProperties props) {
        this.webex = webex;
        this.secrets = secrets;
        this.repo = repo;
        this.props = props;
    }

    public Subscription create(String tenant, String resource, String event, String filter) {
        String base = props.getPublicBaseUrl();
        if (base == null || base.isBlank()) {
            throw new IllegalStateException(
                "PUBLIC_BASE_URL is not configured; set it to your public tunnel URL before creating webhooks");
        }
        base = base.replaceAll("/+$", "");
        String targetUrl = base + "/ingest/webex/" + tenant;

        // Reuse the tenant's existing secret, or mint one and persist it.
        String secret = secrets.webhookSecret("webex", tenant)
                .map(b -> new String(b, StandardCharsets.UTF_8))
                .orElseGet(() -> {
                    String s = newSecret();
                    secrets.upsertWebhookSecret("webex", tenant, s);
                    return s;
                });

        String name = ("sluice-" + tenant + "-" + resource + "-" + event);
        String id = webex.create(name, targetUrl, resource, event, secret, filter);

        Subscription sub = new Subscription(id, tenant, "webex", resource, event,
                filter, targetUrl, "active", OffsetDateTime.now());
        repo.insert(sub);
        return sub;
    }

    public List<Subscription> list(String tenant) {
        return repo.findByTenant(tenant);
    }

    public void delete(String tenant, String id) {
        repo.findById(id)
                .filter(s -> s.tenant().equals(tenant))
                .orElseThrow(() -> new ResourceNotFoundException(
                        "subscription " + id + " not found for tenant " + tenant));
        webex.delete(id);
        repo.delete(id);
    }

    private static String newSecret() {
        byte[] b = new byte[32];
        RNG.nextBytes(b);
        return HexFormat.of().formatHex(b);
    }
}
