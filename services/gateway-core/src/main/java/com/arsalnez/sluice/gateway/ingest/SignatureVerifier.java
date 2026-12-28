package com.arsalnez.sluice.gateway.ingest;

import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Locale;

/**
 * Webex webhook signature verification.
 *
 * <p>Rules (PRD FR2 / Design "Signature verification"):
 * <ul>
 *   <li>HMAC is computed over the <strong>raw request bytes</strong>, exactly as received,
 *       captured <em>before</em> any JSON parsing.</li>
 *   <li>Prefer {@code X-Webex-Signature} (HMAC-SHA256 or SHA512) where present;
 *       fall back to {@code X-Spark-Signature} (HMAC-SHA1).</li>
 *   <li>The algorithm for {@code X-Webex-Signature} is inferred from the hex length
 *       (64 → SHA256, 128 → SHA512).</li>
 *   <li>Comparison is <strong>constant-time</strong>.</li>
 * </ul>
 * Header case is handled by the caller (servlet {@code getHeader} is case-insensitive),
 * which matters because Webex may lowercase header names over HTTP/2.
 */
@Component
public class SignatureVerifier {

    private static final HexFormat HEX = HexFormat.of();

    public enum Algorithm {
        SHA1("HmacSHA1", 40),
        SHA256("HmacSHA256", 64),
        SHA512("HmacSHA512", 128);

        final String jcaName;
        final int hexLength;
        Algorithm(String jcaName, int hexLength) { this.jcaName = jcaName; this.hexLength = hexLength; }
    }

    /**
     * Verify a Webex delivery. {@code webexSig} (X-Webex-Signature) wins over
     * {@code sparkSig} (X-Spark-Signature) when both are present.
     *
     * @return true iff a signature header is present and matches.
     */
    public boolean verifyWebex(byte[] secret, byte[] rawBody, String webexSig, String sparkSig) {
        if (secret == null || secret.length == 0) {
            return false;
        }
        // X-Webex-Signature is a comma-separated list of "ALG=hex" tokens
        // (e.g. "SHA-256=<hex>, SHA-512=<hex>"); a bare hex value is also accepted for
        // back-compat. Verify if ANY listed digest matches.
        if (webexSig != null && !webexSig.isBlank()) {
            for (String part : webexSig.split(",")) {
                String token = part.trim();
                if (token.isEmpty()) {
                    continue;
                }
                int eq = token.indexOf('=');
                if (eq >= 0) {
                    Algorithm alg = algorithmFromLabel(token.substring(0, eq));
                    String hex = token.substring(eq + 1).trim();
                    if (alg != null && matches(secret, rawBody, hex, alg)) {
                        return true;
                    }
                } else {
                    // Bare hex: infer algorithm from length (64 -> SHA256, 128 -> SHA512).
                    Algorithm alg = (token.length() == Algorithm.SHA512.hexLength)
                            ? Algorithm.SHA512 : Algorithm.SHA256;
                    if (matches(secret, rawBody, token, alg)) {
                        return true;
                    }
                }
            }
            return false; // header present but no listed digest matched -> reject (Webex preferred)
        }
        // Fall back to the legacy X-Spark-Signature (HMAC-SHA1) only when X-Webex is absent.
        if (sparkSig != null && !sparkSig.isBlank()) {
            return matches(secret, rawBody, sparkSig.trim(), Algorithm.SHA1);
        }
        return false;
    }

    /** Map a Webex algorithm label such as "SHA-256" / "sha256" to an {@link Algorithm}. */
    private static Algorithm algorithmFromLabel(String label) {
        switch (label.toUpperCase(Locale.ROOT).replace("-", "").trim()) {
            case "SHA1":   return Algorithm.SHA1;
            case "SHA256": return Algorithm.SHA256;
            case "SHA512": return Algorithm.SHA512;
            default:       return null;
        }
    }

    /** Low-level check used by tests: HMAC(alg, secret, body) == providedHex (constant-time). */
    public boolean matches(byte[] secret, byte[] rawBody, String providedHex, Algorithm alg) {
        if (providedHex == null || providedHex.isBlank()) {
            return false;
        }
        byte[] expected = hmac(alg.jcaName, secret, rawBody);
        String expectedHex = HEX.formatHex(expected);
        // Normalise case; compare as bytes in constant time.
        byte[] a = expectedHex.getBytes(StandardCharsets.US_ASCII);
        byte[] b = providedHex.toLowerCase(Locale.ROOT).getBytes(StandardCharsets.US_ASCII);
        return MessageDigest.isEqual(a, b);
    }

    /**
     * Constant-time string equality (used for Meraki's {@code sharedSecret}, which is
     * carried in the body rather than as an HMAC header).
     */
    public boolean constantTimeEquals(String expected, String provided) {
        if (expected == null || provided == null) {
            return false;
        }
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                provided.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] hmac(String jcaName, byte[] secret, byte[] body) {
        try {
            Mac mac = Mac.getInstance(jcaName);
            mac.init(new SecretKeySpec(secret, jcaName));
            return mac.doFinal(body == null ? new byte[0] : body);
        } catch (Exception e) {
            throw new IllegalStateException("HMAC computation failed for " + jcaName, e);
        }
    }
}
