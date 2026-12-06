package org.apache.kafka.connect.converters.payloadcrypto;

import java.util.Map;

/**
 * Source of the client's master keys. This is the extension point for key custody: the library
 * ships {@link StaticKeyProvider}; anything that keeps the key in a system the client controls
 * (their own Vault, their own cloud KMS account, an HSM) can implement this interface.
 *
 * <p>Implementations must be thread-safe: producers call serializers from any application thread.
 * Configure an implementation with {@link PayloadEncryptionConfig#KEY_PROVIDER_CLASS}; it needs a
 * public no-arg constructor and receives the full client configuration in {@link #configure}.
 */
public interface KeyProvider extends AutoCloseable {

    default void configure(Map<String, ?> configs) {
    }

    /**
     * The key new records are encrypted with. Called for every record, so it must be cheap, and it
     * should return the <em>same instance</em> while the key is unchanged: a different instance makes
     * the cipher start a new session (new salt, new HKDF derivation).
     */
    MasterKey activeKey();

    /** The key with the given id, or {@code null} if this provider does not know it. */
    MasterKey key(String keyId);

    @Override
    default void close() {
    }
}
