package com.arsalnez.sluice.gateway.tenant;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * Dev convenience: after the schema is migrated, auto-provision a tenant from the
 * env-supplied secrets so webhooks can be sent immediately without first calling
 * the subscription API. Disabled by leaving {@code sluice.bootstrap-tenant} empty.
 */
@Component
public class TenantBootstrap implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(TenantBootstrap.class);

    private final SluiceProperties props;
    private final TenantSecretService secrets;

    public TenantBootstrap(SluiceProperties props, TenantSecretService secrets) {
        this.props = props;
        this.secrets = secrets;
    }

    @Override
    public void run(ApplicationArguments args) {
        String tenant = props.getBootstrapTenant();
        if (tenant == null || tenant.isBlank()) {
            return;
        }
        String webexSecret = props.getWebex().getWebhookSecret();
        if (webexSecret != null && !webexSecret.isBlank()) {
            secrets.upsertWebhookSecret("webex", tenant, webexSecret);
            log.info("Bootstrapped webex secret for tenant '{}'", tenant);
        }
        String merakiSecret = props.getMeraki().getWebhookSecret();
        if (merakiSecret != null && !merakiSecret.isBlank()) {
            secrets.upsertWebhookSecret("meraki", tenant, merakiSecret);
            log.info("Bootstrapped meraki secret for tenant '{}'", tenant);
        }
    }
}
