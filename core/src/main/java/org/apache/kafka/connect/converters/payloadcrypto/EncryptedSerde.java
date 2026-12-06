package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;
import java.util.Objects;

/**
 * {@link Serde} wrapper for Kafka Streams.
 *
 * <p>Kafka Streams does not call {@code configure} on serdes passed via {@code Consumed.with},
 * {@code Produced.with} or {@code Materialized}, so in the DSL use the programmatic constructor and
 * configure the inner serde yourself:
 * <pre>
 * SpecificAvroSerde&lt;Payment&gt; avro = new SpecificAvroSerde&lt;&gt;();
 * avro.configure(Map.of("schema.registry.url", url), false);
 * Serde&lt;Payment&gt; encrypted = new EncryptedSerde&lt;&gt;(avro, StaticKeyProvider.single("k1", base64Key));
 * </pre>
 * Changelog and repartition topics written through this serde are encrypted too.
 *
 * <p>The no-arg constructor exists for {@code default.value.serde}; it reads
 * {@link PayloadEncryptionConfig#INNER_SERDE} and the key provider settings in {@link #configure}.
 */
public class EncryptedSerde<T> implements Serde<T> {

    private Serde<T> inner;
    private KeyProvider keyProvider;
    private boolean bindTopic;
    private boolean cleartextSchemaId;
    private EncryptingSerializer<T> serializer;
    private DecryptingDeserializer<T> deserializer;

    public EncryptedSerde() {
    }

    public EncryptedSerde(Serde<T> inner, KeyProvider keyProvider) {
        this(inner, keyProvider, false);
    }

    public EncryptedSerde(Serde<T> inner, KeyProvider keyProvider, boolean bindTopic) {
        this(inner, keyProvider, bindTopic, false);
    }

    /** @param cleartextSchemaId see {@link PayloadEncryptionConfig#CLEARTEXT_SCHEMA_ID} */
    public EncryptedSerde(Serde<T> inner, KeyProvider keyProvider, boolean bindTopic, boolean cleartextSchemaId) {
        this.inner = Objects.requireNonNull(inner, "inner");
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        this.bindTopic = bindTopic;
        this.cleartextSchemaId = cleartextSchemaId;
        build();
    }

    private void build() {
        serializer = new EncryptingSerializer<>(inner.serializer(), keyProvider, bindTopic, cleartextSchemaId);
        deserializer = new DecryptingDeserializer<>(inner.deserializer(), keyProvider, false);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void configure(Map<String, ?> configs, boolean isKey) {
        if (inner == null) {
            inner = ConfigUtil.newInstance(configs, PayloadEncryptionConfig.INNER_SERDE, Serde.class, null);
            keyProvider = ConfigUtil.keyProviderFromConfig(configs);
            bindTopic = ConfigUtil.getBoolean(configs, PayloadEncryptionConfig.BIND_TOPIC, false);
            cleartextSchemaId = ConfigUtil.getBoolean(configs, PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, true);
            build();
        }
        // Forwards to the inner serializer/deserializer; rejects isKey=true.
        serializer.configure(configs, isKey);
        deserializer.configure(configs, isKey);
    }

    @Override
    public Serializer<T> serializer() {
        return serializer;
    }

    @Override
    public Deserializer<T> deserializer() {
        return deserializer;
    }

    @Override
    public void close() {
        if (serializer != null) {
            serializer.close();
        }
        if (deserializer != null) {
            deserializer.close();
        }
        if (keyProvider != null) {
            keyProvider.close();
        }
    }
}
