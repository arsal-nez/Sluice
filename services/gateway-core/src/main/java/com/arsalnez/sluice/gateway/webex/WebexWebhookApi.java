package com.arsalnez.sluice.gateway.webex;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Thin client for Webex webhook management (FR7): {@code POST/GET/DELETE /webhooks}.
 * Uses the bot token. Keeps developers out of the Webex API directly.
 *
 * <p>Docs: developer.webex.com/messaging/docs/api/v1/webhooks
 */
@Component
public class WebexWebhookApi {

    private static final Logger log = LoggerFactory.getLogger(WebexWebhookApi.class);

    private final RestClient http;
    private final SluiceProperties props;

    public WebexWebhookApi(SluiceProperties props, RestClient.Builder builder) {
        this.props = props;
        this.http = builder.baseUrl(props.getWebex().getApiBase()).build();
    }

    /** Create a Webex webhook; returns its id. */
    public String create(String name, String targetUrl, String resource, String event,
                         String secret, String filter) {
        requireToken();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("targetUrl", targetUrl);
        body.put("resource", resource);
        body.put("event", event);
        body.put("secret", secret);
        if (filter != null && !filter.isBlank()) {
            body.put("filter", filter);
        }
        JsonNode res = http.post()
                .uri("/webhooks")
                .header("Authorization", "Bearer " + props.getWebex().getBotToken())
                .header("Content-Type", "application/json")
                .body(body)
                .retrieve()
                .body(JsonNode.class);
        String id = res == null ? null : res.path("id").asText(null);
        if (id == null) {
            throw new IllegalStateException("Webex did not return a webhook id");
        }
        log.info("Created Webex webhook id={} resource={} event={}", id, resource, event);
        return id;
    }

    /** Delete a Webex webhook by id. */
    public void delete(String id) {
        requireToken();
        http.delete()
                .uri("/webhooks/{id}", id)
                .header("Authorization", "Bearer " + props.getWebex().getBotToken())
                .retrieve()
                .toBodilessEntity();
        log.info("Deleted Webex webhook id={}", id);
    }

    private void requireToken() {
        String t = props.getWebex().getBotToken();
        if (t == null || t.isBlank()) {
            throw new IllegalStateException("WEBEX_BOT_TOKEN is not configured; cannot manage webhooks");
        }
    }
}
