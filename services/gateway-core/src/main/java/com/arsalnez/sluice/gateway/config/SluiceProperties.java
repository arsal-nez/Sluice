package com.arsalnez.sluice.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * Strongly-typed binding for the {@code sluice.*} configuration tree.
 */
@ConfigurationProperties(prefix = "sluice")
public class SluiceProperties {

    /** Base64-encoded 32-byte AES key used to encrypt tenant secrets at rest. */
    private String masterKey = "";

    /** If set, a tenant with this name is auto-provisioned from env secrets on startup (dev convenience). */
    private String bootstrapTenant = "dev";

    /** Optional prefix applied to every Kafka topic name. */
    private String topicPrefix = "";

    /** Public HTTPS base URL (tunnel) that Webex/Meraki reach; used as webhook targetUrl. */
    private String publicBaseUrl = "";

    private final Outbox outbox = new Outbox();
    @NestedConfigurationProperty
    private final Webex webex = new Webex();
    @NestedConfigurationProperty
    private final Meraki meraki = new Meraki();

    public String getMasterKey() { return masterKey; }
    public void setMasterKey(String masterKey) { this.masterKey = masterKey; }

    public String getBootstrapTenant() { return bootstrapTenant; }
    public void setBootstrapTenant(String bootstrapTenant) { this.bootstrapTenant = bootstrapTenant; }

    public String getTopicPrefix() { return topicPrefix; }
    public void setTopicPrefix(String topicPrefix) { this.topicPrefix = topicPrefix; }

    public String getPublicBaseUrl() { return publicBaseUrl; }
    public void setPublicBaseUrl(String publicBaseUrl) { this.publicBaseUrl = publicBaseUrl; }

    public Outbox getOutbox() { return outbox; }
    public Webex getWebex() { return webex; }
    public Meraki getMeraki() { return meraki; }

    public static class Outbox {
        private long pollIntervalMs = 500;
        private int batchSize = 200;
        public long getPollIntervalMs() { return pollIntervalMs; }
        public void setPollIntervalMs(long v) { this.pollIntervalMs = v; }
        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int v) { this.batchSize = v; }
    }

    public static class Webex {
        private String apiBase = "https://webexapis.com/v1";
        private String botToken = "";
        private String webhookSecret = "";
        public String getApiBase() { return apiBase; }
        public void setApiBase(String v) { this.apiBase = v; }
        public String getBotToken() { return botToken; }
        public void setBotToken(String v) { this.botToken = v; }
        public String getWebhookSecret() { return webhookSecret; }
        public void setWebhookSecret(String v) { this.webhookSecret = v; }
    }

    public static class Meraki {
        private String apiBase = "https://api.meraki.com/api/v1";
        private String apiKey = "";
        private String webhookSecret = "";
        public String getApiBase() { return apiBase; }
        public void setApiBase(String v) { this.apiBase = v; }
        public String getApiKey() { return apiKey; }
        public void setApiKey(String v) { this.apiKey = v; }
        public String getWebhookSecret() { return webhookSecret; }
        public void setWebhookSecret(String v) { this.webhookSecret = v; }
    }
}
