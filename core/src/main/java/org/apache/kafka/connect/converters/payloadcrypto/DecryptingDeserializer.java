package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;
import java.util.Objects;

/**
 * Decorates any {@link Deserializer}: the record value is decrypted first, then handed to the inner
 * deserializer exactly as the inner serializer produced it.
 *
 * <pre>
 * value.deserializer=org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer
 * payload.encryption.inner.deserializer=io.confluent.kafka.serializers.KafkaAvroDeserializer
 * payload.encryption.static.keys.file=/etc/kafka-keys/payload.keys
 * </pre>
 *
 * <p>A record that fails authentication (wrong key, tampering) or whose key id is unknown raises a
 * {@link SerializationException}; the consumer surfaces it as a {@code RecordDeserializationException}
 * with topic, partition and offset, so the application can decide to skip or stop.
 */
public class DecryptingDeserializer<T> implements Deserializer<T> {

    private Deserializer<T> inner;
    private KeyProvider keyProvider;
    private boolean ownsKeyProvider;
    private PayloadCipher cipher;
    private Boolean allowPlaintext;

    public DecryptingDeserializer() {
    }

    public DecryptingDeserializer(Deserializer<T> inner) {
        this.inner = Objects.requireNonNull(inner, "inner");
    }

    public DecryptingDeserializer(Deserializer<T> inner, KeyProvider keyProvider) {
        this(inner, keyProvider, false);
    }

    public DecryptingDeserializer(Deserializer<T> inner, KeyProvider keyProvider, boolean allowPlaintext) {
        this.inner = Objects.requireNonNull(inner, "inner");
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        this.cipher = new PayloadCipher(keyProvider, false);
        this.allowPlaintext = allowPlaintext;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void configure(Map<String, ?> configs, boolean isKey) {
        if (isKey) {
            throw new ConfigException(getClass().getSimpleName()
                    + " decrypts record values only; use it as value.deserializer");
        }
        if (inner == null) {
            inner = ConfigUtil.newInstance(configs, PayloadEncryptionConfig.INNER_DESERIALIZER, Deserializer.class, null);
        }
        inner.configure(configs, false);
        if (cipher == null) {
            if (keyProvider == null) {
                keyProvider = ConfigUtil.keyProviderFromConfig(configs);
                ownsKeyProvider = true;
            }
            cipher = new PayloadCipher(keyProvider, false);
        }
        if (allowPlaintext == null) {
            allowPlaintext = ConfigUtil.getBoolean(configs, PayloadEncryptionConfig.ALLOW_PLAINTEXT, false);
        }
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        return ready().deserialize(topic, open(topic, data));
    }

    @Override
    public T deserialize(String topic, Headers headers, byte[] data) {
        return ready().deserialize(topic, headers, open(topic, data));
    }

    private byte[] open(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        if (PayloadCipher.isSealed(data)) {
            return cipher.open(topic, data);
        }
        if (Boolean.TRUE.equals(allowPlaintext)) {
            return data;
        }
        throw new SerializationException("Record value on topic '" + topic + "' is not payload-encrypted. Set "
                + PayloadEncryptionConfig.ALLOW_PLAINTEXT + "=true only while migrating a topic.");
    }

    private Deserializer<T> ready() {
        if (inner == null || cipher == null) {
            throw new IllegalStateException(getClass().getSimpleName() + " is not configured");
        }
        return inner;
    }

    public Deserializer<T> inner() {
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
