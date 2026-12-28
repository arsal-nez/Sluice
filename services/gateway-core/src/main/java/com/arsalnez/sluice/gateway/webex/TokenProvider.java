package com.arsalnez.sluice.gateway.webex;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import com.fasterxml.jackson.databind.JsonNode;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.RestClient;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Supplies the Webex bearer token for callbacks and refreshes it on 401.
 *
 * <p>By default uses the static bot token (which does not expire like the 12h portal
 * token). If an OAuth integration is configured (client id/secret + refresh token),
 * {@link #refresh()} exchanges the refresh token for a new access token.
 */
@Component
public class TokenProvider {

    private static final Logger log = LoggerFactory.getLogger(TokenProvider.class);

    private final SluiceProperties props;
    private final RestClient http;
    private final Counter refreshes;
    private final AtomicReference<String> token = new AtomicReference<>();

    public TokenProvider(SluiceProperties props, RestClient.Builder builder, MeterRegistry metrics) {
        this.props = props;
        this.http = builder.build();
        this.refreshes = Counter.builder("sluice.webex.token.refresh").register(metrics);
        this.token.set(props.getWebex().getBotToken());
    }

    public String current() {
        return token.get();
    }

    /**
     * @return true if a new token was obtained (so the caller may retry once).
     */
    public synchronized boolean refresh() {
        var oauth = props.getWebex();
        String clientId = System.getenv("WEBEX_OAUTH_CLIENT_ID");
        String clientSecret = System.getenv("WEBEX_OAUTH_CLIENT_SECRET");
        String refreshToken = System.getenv("WEBEX_OAUTH_REFRESH_TOKEN");
        if (isBlank(clientId) || isBlank(clientSecret) || isBlank(refreshToken)) {
            log.warn("No OAuth integration configured; cannot refresh Webex token");
            return false;
        }
        MultiValueMap<String, String> form = new LinkedMultiValueMap<>();
        form.add("grant_type", "refresh_token");
        form.add("client_id", clientId);
        form.add("client_secret", clientSecret);
        form.add("refresh_token", refreshToken);
        try {
            JsonNode body = http.post()
                    .uri(oauth.getApiBase() + "/access_token")
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .body(form)
                    .retrieve()
                    .body(JsonNode.class);
            String access = body == null ? null : body.path("access_token").asText(null);
            if (isBlank(access)) {
                return false;
            }
            token.set(access);
            refreshes.increment();
            log.info("Refreshed Webex access token");
            return true;
        } catch (Exception e) {
            log.warn("Webex token refresh failed: {}", e.getMessage());
            return false;
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
