package org.apache.kafka.connect.converters.payloadcrypto.connect;

import org.apache.kafka.connect.converters.payloadcrypto.ConfigUtil;
import org.apache.kafka.connect.converters.payloadcrypto.KeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadCipher;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.storage.Converter;

import java.util.Map;
import java.util.Objects;

/**
 * Kafka Connect counterpart of {@code EncryptingSerializer}/{@code DecryptingDeserializer}: wraps any
 * {@link Converter}. Sink connectors decrypt ({@link #toConnectData}), source connectors encrypt
 * ({@link #fromConnectData}). The wire format is identical, so a Connect sink reads what a plain
 * producer wrote with the serde, and vice versa.
 *
 * <p>Connector configuration (all {@code value.converter.*} settings reach both this class and the
 * inner converter, with the prefix stripped by Connect):
 * <pre>
 * value.converter=org.apache.kafka.connect.converters.payloadcrypto.connect.EncryptedConverter
 * value.converter.payload.encryption.inner.converter=io.confluent.connect.avro.AvroConverter
 * value.converter.schema.registry.url=http://schema-registry:8081
 * value.converter.payload.encryption.static.keys=${file:/opt/kafka/secrets/payload.properties:keys}
 * </pre>
 * Never put the key itself into connector configuration: it is stored in clear in the config topic and
 * returned by the REST API. Reference it through a {@code ConfigProvider} as above.
 *
 * <p><b>Class loading:</b> the inner converter is loaded by this plugin's class loader, so it must be
 * installed in the same plugin directory as this converter (or be on the worker classpath, like the
 * Apache Kafka built-in converters).
 */
public class EncryptedConverter implements Converter {

    public static final String INNER_CONVERTER = PayloadEncryptionConfig.PREFIX + "inner.converter";

    private Converter inner;
    private KeyProvider keyProvider;
    private boolean ownsKeyProvider;
    private PayloadCipher cipher;
    private Boolean allowPlaintext;

    /** Used by Connect. */
    public EncryptedConverter() {
    }

    /** Programmatic construction, e.g. in tests or embedded Connect-style code. */
    public EncryptedConverter(Converter inner, KeyProvider keyProvider, boolean bindTopic, boolean allowPlaintext) {
        this(inner, keyProvider, bindTopic, allowPlaintext, false);
    }

    /** @param cleartextSchemaId see {@link PayloadEncryptionConfig#CLEARTEXT_SCHEMA_ID} */
    public EncryptedConverter(Converter inner, KeyProvider keyProvider, boolean bindTopic, boolean allowPlaintext,
                              boolean cleartextSchemaId) {
        this.inner = Objects.requireNonNull(inner, "inner");
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        this.cipher = new PayloadCipher(keyProvider, bindTopic, cleartextSchemaId);
        this.allowPlaintext = allowPlaintext;
    }

    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        if (isKey) {
            throw new ConfigException(getClass().getSimpleName()
                    + " encrypts record values only; use it as value.converter");
        }
        if (inner == null) {
            inner = ConfigUtil.newInstance(configs, INNER_CONVERTER, Converter.class, null);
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
        if (allowPlaintext == null) {
            allowPlaintext = ConfigUtil.getBoolean(configs, PayloadEncryptionConfig.ALLOW_PLAINTEXT, false);
        }
    }

    // ------------------------------------------------------------------ source side: encrypt

    @Override
    public byte[] fromConnectData(String topic, Schema schema, Object value) {
        return seal(topic, ready().fromConnectData(topic, schema, value));
    }

    @Override
    public byte[] fromConnectData(String topic, Headers headers, Schema schema, Object value) {
        return seal(topic, ready().fromConnectData(topic, headers, schema, value));
    }

    // ------------------------------------------------------------------ sink side: decrypt

    @Override
    public SchemaAndValue toConnectData(String topic, byte[] value) {
        return ready().toConnectData(topic, open(topic, value));
    }

    @Override
    public SchemaAndValue toConnectData(String topic, Headers headers, byte[] value) {
        return ready().toConnectData(topic, headers, open(topic, value));
    }

    // ------------------------------------------------------------------

    private byte[] seal(String topic, byte[] plaintext) {
        return plaintext == null ? null : cipher.seal(topic, plaintext);
    }

    private byte[] open(String topic, byte[] value) {
        if (value == null) {
            return null;
        }
        if (PayloadCipher.isSealed(value)) {
            return cipher.open(topic, value);
        }
        if (Boolean.TRUE.equals(allowPlaintext)) {
            return value;
        }
        throw new SerializationException("Record value on topic '" + topic + "' is not payload-encrypted. Set "
                + PayloadEncryptionConfig.ALLOW_PLAINTEXT + "=true only while migrating a topic.");
    }

    private Converter ready() {
        if (inner == null || cipher == null) {
            throw new IllegalStateException(getClass().getSimpleName() + " is not configured");
        }
        return inner;
    }

    public Converter inner() {
        return inner;
    }

    /** Converter extends Closeable in recent Kafka versions; harmless where it does not. */
    public void close() {
        Object i = inner;
        if (i instanceof AutoCloseable) {
            try {
                ((AutoCloseable) i).close();
            } catch (Exception ignored) {
                // best effort
            }
        }
        if (ownsKeyProvider && keyProvider != null) {
            keyProvider.close();
        }
    }
}
