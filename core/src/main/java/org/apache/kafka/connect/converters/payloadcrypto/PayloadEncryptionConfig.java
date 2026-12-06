package org.apache.kafka.connect.converters.payloadcrypto;

/**
 * Configuration keys understood by {@link EncryptingSerializer}, {@link DecryptingDeserializer},
 * {@link EncryptedSerde} and {@link StaticKeyProvider}.
 *
 * <p>They are passed through the normal producer / consumer / Streams configuration map. Kafka
 * logs unknown config <em>names</em> as a warning but never their values, so key material placed
 * here does not end up in the client's startup log. Prefer {@link #STATIC_KEYS_FILE} anyway, so the
 * key lives in a mounted secret and not in application properties.
 */
public final class PayloadEncryptionConfig {

    private PayloadEncryptionConfig() {
    }

    public static final String PREFIX = "payload.encryption.";

    /** Class name of the serializer that produces the plaintext bytes (the "vendor" serializer). */
    public static final String INNER_SERIALIZER = PREFIX + "inner.serializer";

    /** Class name of the deserializer that consumes the decrypted bytes. */
    public static final String INNER_DESERIALIZER = PREFIX + "inner.deserializer";

    /** Class name of the inner {@code Serde}, used by the no-arg {@link EncryptedSerde} (Kafka Streams default serde). */
    public static final String INNER_SERDE = PREFIX + "inner.serde";

    /** Class name of the {@link KeyProvider}. Default: {@link StaticKeyProvider}. */
    public static final String KEY_PROVIDER_CLASS = PREFIX + "key.provider.class";

    /**
     * If {@code true}, the topic name is part of the GCM additional authenticated data, so a ciphertext
     * copied to another topic fails to decrypt. Default {@code false}, because MirrorMaker 2 with the
     * default replication policy renames topics ({@code source.topic}) and the copies would no longer
     * decrypt on the target cluster. The flag is recorded in every record, so consumers need no config.
     */
    public static final String BIND_TOPIC = PREFIX + "bind.topic";

    /**
     * Serializer / source converter. If {@code true} and the inner serializer produced the Confluent wire
     * format ({@code 0x00 | 4-byte schema id | body}), the 5-byte prefix stays in clear and only the body is
     * encrypted. Schema-Registry-aware tools can then read the schema id, and replication tooling can
     * translate it. The prefix is deliberately <em>not</em> authenticated, otherwise a translated id
     * would fail decryption. Deserializers detect the layout automatically. Default {@code true}; set {@code false} to encrypt the whole payload including the prefix.
     */
    public static final String CLEARTEXT_SCHEMA_ID = PREFIX + "cleartext.schema.id";

    /**
     * Deserializer only. If {@code true}, records without the encryption magic bytes are passed to the
     * inner deserializer unchanged. Meant for migrating an existing topic; default {@code false}.
     */
    public static final String ALLOW_PLAINTEXT = PREFIX + "allow.plaintext";

    /** {@link StaticKeyProvider}: inline keys, {@code id1:BASE64,id2:BASE64}. Each key is 32 bytes (AES-256). */
    public static final String STATIC_KEYS = PREFIX + "static.keys";

    /** {@link StaticKeyProvider}: file with one {@code id:BASE64} per line, {@code #} comments allowed. */
    public static final String STATIC_KEYS_FILE = PREFIX + "static.keys.file";

    /** {@link StaticKeyProvider}: id of the key used for encryption. Optional when exactly one key is configured. */
    public static final String STATIC_ACTIVE_KEY_ID = PREFIX + "static.active.key.id";
}
