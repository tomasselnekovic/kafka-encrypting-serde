package org.apache.kafka.connect.converters.payloadcrypto;

import java.util.Arrays;
import java.util.Base64;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * A client-owned 256-bit master key and its identifier.
 *
 * <p>The master key never encrypts data directly: each serializer instance derives a fresh session
 * key from it with HKDF-SHA256 and a random salt (see {@link PayloadCipher}). The id is written in
 * clear into every record so consumers can pick the right key during rotation. Ids must be
 * immutable: never reuse an id for different key material.
 */
public final class MasterKey {

    public static final int KEY_LENGTH_BYTES = 32;
    private static final Pattern ID_PATTERN = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private final String id;
    private final byte[] material;

    public MasterKey(String id, byte[] material) {
        Objects.requireNonNull(id, "key id");
        Objects.requireNonNull(material, "key material");
        if (!ID_PATTERN.matcher(id).matches()) {
            throw new IllegalArgumentException(
                    "Invalid key id '" + id + "': 1-64 characters of [A-Za-z0-9._-]");
        }
        if (material.length != KEY_LENGTH_BYTES) {
            throw new IllegalArgumentException("Key '" + id + "' must be " + KEY_LENGTH_BYTES
                    + " bytes (AES-256), got " + material.length);
        }
        this.id = id;
        this.material = material.clone();
    }

    public static MasterKey fromBase64(String id, String base64) {
        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(base64.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Key '" + id + "' is not valid base64", e);
        }
        try {
            return new MasterKey(id, decoded);
        } finally {
            Arrays.fill(decoded, (byte) 0);
        }
    }

    public String id() {
        return id;
    }

    /** Internal access without copying; callers must not modify or leak the array. */
    byte[] materialUnsafe() {
        return material;
    }

    boolean sameMaterial(MasterKey other) {
        return java.security.MessageDigest.isEqual(material, other.material);
    }

    @Override
    public String toString() {
        return "MasterKey[id=" + id + ", material=***]";
    }
}
