package com.arsalnez.sluice.gateway.crypto;

import com.arsalnez.sluice.gateway.config.SluiceProperties;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.security.SecureRandom;
import java.util.Base64;

/**
 * AES-256-GCM encryption for tenant secrets at rest.
 *
 * <p>Output layout is {@code iv (12 bytes) || ciphertext+tag}. The key is the
 * base64-decoded {@code sluice.master-key} and must be exactly 32 bytes.
 */
@Component
public class SecretCipher {

    private static final int IV_LENGTH = 12;      // GCM standard nonce length
    private static final int TAG_BITS = 128;
    private static final String TRANSFORM = "AES/GCM/NoPadding";

    private final SecretKeySpec key;
    private final SecureRandom random = new SecureRandom();

    public SecretCipher(SluiceProperties props) {
        String b64 = props.getMasterKey();
        if (b64 == null || b64.isBlank()) {
            throw new IllegalStateException(
                "sluice.master-key (GATEWAY_MASTER_KEY) is required. Generate one with: openssl rand -base64 32");
        }
        byte[] raw;
        try {
            raw = Base64.getDecoder().decode(b64.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("GATEWAY_MASTER_KEY must be valid base64", e);
        }
        if (raw.length != 32) {
            throw new IllegalStateException(
                "GATEWAY_MASTER_KEY must decode to exactly 32 bytes (got " + raw.length + ")");
        }
        this.key = new SecretKeySpec(raw, "AES");
    }

    public byte[] encrypt(byte[] plaintext) {
        try {
            byte[] iv = new byte[IV_LENGTH];
            random.nextBytes(iv);
            Cipher cipher = Cipher.getInstance(TRANSFORM);
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            byte[] ct = cipher.doFinal(plaintext);
            byte[] out = new byte[iv.length + ct.length];
            System.arraycopy(iv, 0, out, 0, iv.length);
            System.arraycopy(ct, 0, out, iv.length, ct.length);
            return out;
        } catch (Exception e) {
            throw new IllegalStateException("encryption failed", e);
        }
    }

    public byte[] decrypt(byte[] blob) {
        try {
            if (blob == null || blob.length <= IV_LENGTH) {
                throw new IllegalArgumentException("ciphertext too short");
            }
            byte[] iv = new byte[IV_LENGTH];
            System.arraycopy(blob, 0, iv, 0, IV_LENGTH);
            Cipher cipher = Cipher.getInstance(TRANSFORM);
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            return cipher.doFinal(blob, IV_LENGTH, blob.length - IV_LENGTH);
        } catch (Exception e) {
            throw new IllegalStateException("decryption failed", e);
        }
    }
}
