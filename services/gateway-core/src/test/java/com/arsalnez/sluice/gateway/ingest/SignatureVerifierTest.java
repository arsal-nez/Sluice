package com.arsalnez.sluice.gateway.ingest;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Known-answer tests for HMAC signature verification (vectors computed with Python's
 * hmac/hashlib). Covers SHA1 / SHA256 / SHA512, a tampered body, a lowercase-header
 * case, header preference, and wrong-secret rejection.
 */
class SignatureVerifierTest {

    private final SignatureVerifier verifier = new SignatureVerifier();

    private static final byte[] SECRET = "sluice-test-secret".getBytes(StandardCharsets.UTF_8);
    private static final byte[] BODY =
            ("{\"id\":\"wh1\",\"resource\":\"messages\",\"event\":\"created\","
             + "\"created\":\"2026-12-28T10:00:00.000Z\",\"data\":{\"id\":\"msg-123\"}}")
            .getBytes(StandardCharsets.UTF_8);

    private static final String SHA1   = "67e3cc37d7cb2e7bab2994b49a36ad321908d672";
    private static final String SHA256 = "34fc4e7c7b656d14d5d3e5e506f0c52288c5f8cf49a018c0a6e30ab805773599";
    private static final String SHA512 = "905003720c4b8cee47c969f7e2a47b787a4a925bff0c5197e666eab2c5d0fa434"
                                       + "dddd4a692fb69e186a943e0378f096e5da990fe89343943289348ba102d0678";

    @Test
    void acceptsValidSha256WebexSignature() {
        assertThat(verifier.verifyWebex(SECRET, BODY, SHA256, null)).isTrue();
    }

    @Test
    void acceptsValidSha512WebexSignature() {
        assertThat(verifier.verifyWebex(SECRET, BODY, SHA512, null)).isTrue();
    }

    @Test
    void fallsBackToSparkSha1WhenWebexHeaderAbsent() {
        assertThat(verifier.verifyWebex(SECRET, BODY, null, SHA1)).isTrue();
    }

    @Test
    void comparisonIsCaseInsensitiveOnHex() {
        assertThat(verifier.verifyWebex(SECRET, BODY, SHA256.toUpperCase(Locale.ROOT), null)).isTrue();
    }

    @Test
    void rejectsTamperedBody() {
        byte[] tampered = "{\"id\":\"wh1\",\"evil\":true}".getBytes(StandardCharsets.UTF_8);
        assertThat(verifier.verifyWebex(SECRET, tampered, SHA256, null)).isFalse();
    }

    @Test
    void rejectsWrongSecret() {
        byte[] wrong = "not-the-secret".getBytes(StandardCharsets.UTF_8);
        assertThat(verifier.verifyWebex(wrong, BODY, SHA256, null)).isFalse();
    }

    @Test
    void webexHeaderWinsOverSpark() {
        // Valid webex sig + garbage spark -> accepted (webex preferred).
        assertThat(verifier.verifyWebex(SECRET, BODY, SHA256, "deadbeef")).isTrue();
        // Garbage webex sig + valid spark -> rejected (webex preferred, and it fails).
        assertThat(verifier.verifyWebex(SECRET, BODY, "deadbeef", SHA1)).isFalse();
    }

    @Test
    void acceptsRealWebexCombinedHeaderFormat() {
        // Webex actually sends: "SHA-256=<hex>, SHA-512=<hex>" (labelled, comma-separated).
        String combined = "SHA-256=" + SHA256 + ", SHA-512=" + SHA512;
        assertThat(verifier.verifyWebex(SECRET, BODY, combined, SHA1)).isTrue();
    }

    @Test
    void acceptsSingleLabelledWebexToken() {
        assertThat(verifier.verifyWebex(SECRET, BODY, "SHA-256=" + SHA256, null)).isTrue();
        assertThat(verifier.verifyWebex(SECRET, BODY, "SHA-512=" + SHA512, null)).isTrue();
    }

    @Test
    void rejectsLabelledTokenWithWrongHex() {
        assertThat(verifier.verifyWebex(SECRET, BODY, "SHA-256=deadbeef", null)).isFalse();
    }

    @Test
    void rejectsWhenNoSignaturePresent() {
        assertThat(verifier.verifyWebex(SECRET, BODY, null, null)).isFalse();
        assertThat(verifier.verifyWebex(SECRET, BODY, "  ", "")).isFalse();
    }

    @Test
    void rejectsWhenSecretMissing() {
        assertThat(verifier.verifyWebex(new byte[0], BODY, SHA256, null)).isFalse();
    }
}
