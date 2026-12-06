package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;
import java.util.Objects;

/**
 * Decorates any {@link Serializer}: the inner serializer produces its bytes as usual (including
 * Schema Registry registration, magic byte, schema id, headers), then the result is encrypted.
 *
 * <p>Config-driven use (plain producer):
 * <pre>
 * value.serializer=org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer
 * payload.encryption.inner.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer
 * payload.encryption.static.keys.file=/etc/kafka-keys/payload.keys
 * </pre>
 * All other configuration (e.g. {@code schema.registry.url}) is passed to the inner serializer unchanged.
 * The inner serializer is loaded by class name from the application's class path: this library brings
 * no serializer implementation and no dependency of its own.
 *
 * <p>Only for record values. Encrypting keys with a randomized cipher would break partitioning and
 * compaction, so {@code configure(..., isKey=true)} is rejected.
 *
 * <p>{@code null} from the inner serializer stays {@code null}, so tombstones remain tombstones.
 */
public class EncryptingSerializer<T> implements Serializer<T> {

    private Serializer<T> inner;
    private KeyProvider keyProvider;
    private boolean ownsKeyProvider;
    private PayloadCipher cipher;

    /** For configuration through {@code value.serializer}. */
    public EncryptingSerializer() {
    }

    /** Wraps a given serializer; the key provider is created in {@link #configure}. */
    public EncryptingSerializer(Serializer<T> inner) {
        this.inner = Objects.requireNonNull(inner, "inner");
    }

    /** Fully programmatic; ready to use without {@link #configure}. */
    public EncryptingSerializer(Serializer<T> inner, KeyProvider keyProvider) {
        this(inner, keyProvider, false);
    }

    public EncryptingSerializer(Serializer<T> inner, KeyProvider keyProvider, boolean bindTopic) {
        this(inner, keyProvider, bindTopic, false);
    }

    /** @param cleartextSchemaId see {@link PayloadEncryptionConfig#CLEARTEXT_SCHEMA_ID} */
    public EncryptingSerializer(Serializer<T> inner, KeyProvider keyProvider, boolean bindTopic,
                                boolean cleartextSchemaId) {
        this.inner = Objects.requireNonNull(inner, "inner");
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        this.cipher = new PayloadCipher(keyProvider, bindTopic, cleartextSchemaId);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void configure(Map<String, ?> configs, boolean isKey) {
        if (isKey) {
            throw new ConfigException(getClass().getSimpleName()
                    + " encrypts record values only; use it as value.serializer");
        }
        if (inner == null) {
            inner = ConfigUtil.newInstance(configs, PayloadEncryptionConfig.INNER_SERIALIZER, Serializer.class, null);
        }
        inner.configure(configs, false);
        if (cipher == null) {
            if (keyProvider == null) {
                keyProvider = ConfigUtil.keyProviderFromConfig(configs);
                ownsKeyProvider = true;
            }
            cipher = new PayloadCipher(keyProvider,
                    ConfigUtil.getBoolean(configs, PayloadEncryptionConfig.BIND_TOPIC, false),
                    ConfigUtil.getBoolean(configs, PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, true));
        }
    }

    @Override
    public byte[] serialize(String topic, T data) {
        return seal(topic, ready().serialize(topic, data));
    }

    @Override
    public byte[] serialize(String topic, Headers headers, T data) {
        // Header-aware path: inner serializers that write headers (e.g. schema id in headers) keep working.
        return seal(topic, ready().serialize(topic, headers, data));
    }

    private byte[] seal(String topic, byte[] plaintext) {
        return plaintext == null ? null : cipher.seal(topic, plaintext);
    }

    private Serializer<T> ready() {
        if (inner == null || cipher == null) {
            throw new IllegalStateException(getClass().getSimpleName() + " is not configured");
        }
        return inner;
    }

    /** The wrapped serializer, e.g. to inspect vendor-specific state in tests. */
    public Serializer<T> inner() {
        return inner;
    }

    @Override
    public void close() {
        if (inner != null) {
            inner.close();
        }
        if (ownsKeyProvider && keyProvider != null) {
            keyProvider.close();
        }
    }
}
