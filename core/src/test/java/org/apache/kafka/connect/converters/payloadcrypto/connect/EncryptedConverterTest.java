package org.apache.kafka.connect.converters.payloadcrypto.connect;

import org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadCipher;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.StaticKeyProvider;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.StringConverter;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Converter tests with Apache Kafka converters only. Vendor converters (Confluent AvroConverter with
 * Schema Registry) are tested in the compatibility-tests module, so this module needs nothing beyond
 * Maven Central and Apache Kafka.
 */
class EncryptedConverterTest {

    private static final String TOPIC = "payments";
    private static final Schema PAYMENT = SchemaBuilder.struct().name("Payment")
            .field("id", Schema.STRING_SCHEMA)
            .field("iban", Schema.STRING_SCHEMA)
            .field("amountCents", Schema.INT64_SCHEMA)
            .build();

    private final String key = randomKey();

    /** Exactly what Connect hands the converter: value.converter.* with the prefix stripped. */
    private Map<String, Object> config(Class<?> innerConverter) {
        Map<String, Object> c = new HashMap<>();
        c.put(EncryptedConverter.INNER_CONVERTER, innerConverter.getName());
        c.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + key);
        return c;
    }

    private EncryptedConverter converter(Class<?> inner, Map<String, Object> extra) {
        Map<String, Object> cfg = config(inner);
        cfg.putAll(extra);
        EncryptedConverter c = new EncryptedConverter();
        c.configure(cfg, false);
        return c;
    }

    @Test
    void stringConverterRoundTrip() {
        EncryptedConverter c = converter(StringConverter.class, Map.of());
        byte[] wire = c.fromConnectData(TOPIC, Schema.STRING_SCHEMA, "Zürich HB");
        assertThat(PayloadCipher.isEncrypted(wire)).isTrue();
        assertThat(c.toConnectData(TOPIC, wire).value()).isEqualTo("Zürich HB");
    }

    @Test
    void jsonConverterStructRoundTrip() {
        EncryptedConverter c = converter(JsonConverter.class, Map.of("schemas.enable", "true"));
        Struct payment = payment("p-1", "CH9300762011623852957", 12_345);

        byte[] wire = c.fromConnectData(TOPIC, new RecordHeaders(), PAYMENT, payment);
        assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("CH93");

        SchemaAndValue back = c.toConnectData(TOPIC, new RecordHeaders(), wire);
        Struct s = (Struct) back.value();
        assertThat(s.getString("iban")).isEqualTo("CH9300762011623852957");
        assertThat(s.getInt64("amountCents")).isEqualTo(12_345L);
    }

    /** Source path: a Connect source writes, a plain consumer with DecryptingDeserializer reads. */
    @Test
    void consumerReadsWhatTheSourceWrote() {
        byte[] wire = converter(StringConverter.class, Map.of()).fromConnectData(TOPIC, Schema.STRING_SCHEMA, "line 1");
        DecryptingDeserializer<String> de = new DecryptingDeserializer<>(new StringDeserializer(),
                StaticKeyProvider.single("k1", key));
        assertThat(de.deserialize(TOPIC, wire)).isEqualTo("line 1");
    }

    @Test
    void wrongKeyFails() {
        byte[] wire = converter(StringConverter.class, Map.of()).fromConnectData(TOPIC, Schema.STRING_SCHEMA, "x");
        EncryptedConverter other = converter(StringConverter.class,
                Map.of(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + randomKey()));
        assertThatThrownBy(() -> other.toConnectData(TOPIC, wire)).isInstanceOf(SerializationException.class);
    }

    @Test
    void nullsAndPlaintextAndKeyRole() {
        EncryptedConverter c = converter(StringConverter.class, Map.of());
        assertThat(c.fromConnectData(TOPIC, Schema.OPTIONAL_STRING_SCHEMA, null)).isNull();
        assertThat(c.toConnectData(TOPIC, null).value()).isNull();
        assertThatThrownBy(() -> c.toConnectData(TOPIC, "plain".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(SerializationException.class);

        EncryptedConverter migrating = converter(StringConverter.class,
                Map.of(PayloadEncryptionConfig.ALLOW_PLAINTEXT, "true"));
        assertThat(migrating.toConnectData(TOPIC, "plain".getBytes(StandardCharsets.UTF_8)).value()).isEqualTo("plain");

        assertThatThrownBy(() -> new EncryptedConverter().configure(config(StringConverter.class), true))
                .isInstanceOf(ConfigException.class);
    }

    private static Struct payment(String id, String iban, long cents) {
        return new Struct(PAYMENT).put("id", id).put("iban", iban).put("amountCents", cents);
    }

    private static String randomKey() {
        byte[] k = new byte[32];
        new SecureRandom().nextBytes(k);
        return Base64.getEncoder().encodeToString(k);
    }
}
