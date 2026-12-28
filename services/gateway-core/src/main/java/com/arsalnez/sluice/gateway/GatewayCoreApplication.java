package com.arsalnez.sluice.gateway;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Sluice — Webex Event Gateway.
 *
 * <p>The ingest edge: accepts Webex/Meraki webhook deliveries, verifies the HMAC
 * (or Meraki shared secret) over the <em>raw</em> request bytes, de-duplicates
 * via a Postgres idempotency ledger, and writes a transactional-outbox row in the
 * same DB transaction. A relay publishes committed outbox rows to per-resource
 * Kafka topics; a sample consumer reads them.
 */
@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(SluiceProperties.class)
public class GatewayCoreApplication {
    public static void main(String[] args) {
        SpringApplication.run(GatewayCoreApplication.class, args);
    }
}
