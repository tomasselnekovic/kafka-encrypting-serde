package org.apache.kafka.connect.converters.payloadcrypto.connect;

import org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadCipher;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import io.confluent.connect.avro.AvroConverter;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link EncryptedConverter} around Confluent's AvroConverter, with the in-memory Schema Registry. */
class ConfluentAvroConverterCompatibilityTest {

    private static final String TOPIC = "payments";
    private static final Schema PAYMENT = SchemaBuilder.struct().name("Payment")
            .field("id", Schema.STRING_SCHEMA)
            .field("iban", Schema.STRING_SCHEMA)
            .field("amountCents", Schema.INT64_SCHEMA)
            .build();

    private final String key = randomKey();
    private final String scope = "connect-" + UUID.randomUUID();

    @AfterEach
    void dropRegistry() {
        MockSchemaRegistry.dropScope(scope);
    }

    /** Exactly what Connect hands the converter: value.converter.* with the prefix stripped. */
    private Map<String, Object> config(Class<?> innerConverter) {
        Map<String, Object> c = new HashMap<>();
        c.put(EncryptedConverter.INNER_CONVERTER, innerConverter.getName());
        c.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + key);
        c.put("schema.registry.url", "mock://" + scope);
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
    void avroConverterWithSchemaRegistryRoundTrip() throws Exception {
        EncryptedConverter c = converter(AvroConverter.class, Map.of(PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, "false"));
        byte[] wire = c.fromConnectData(TOPIC, PAYMENT, payment("p-2", "CH5604835012345678009", 99));

        assertThat(PayloadCipher.isEncrypted(wire)).isTrue();
        assertThat(MockSchemaRegistry.getClientForScope(scope).getAllSubjects()).contains(TOPIC + "-value");

        Struct s = (Struct) c.toConnectData(TOPIC, wire).value();
        assertThat(s.getString("id")).isEqualTo("p-2");
        assertThat(s.getString("iban")).isEqualTo("CH5604835012345678009");
    }

    @Test
    void avroConverterWithCleartextSchemaId() throws Exception {
        EncryptedConverter c = converter(AvroConverter.class, Map.of(PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, "true"));
        byte[] wire = c.fromConnectData(TOPIC, PAYMENT, payment("p-4", "CH5604835012345678009", 5));

        int registeredId = MockSchemaRegistry.getClientForScope(scope).getLatestSchemaMetadata(TOPIC + "-value").getId();
        assertThat(wire[0]).isZero();
        assertThat(java.nio.ByteBuffer.wrap(wire, 1, 4).getInt()).isEqualTo(registeredId);
        assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("CH56");
        assertThat(((Struct) c.toConnectData(TOPIC, wire).value()).getString("id")).isEqualTo("p-4");
    }

    /** Sink path: a plain producer with EncryptingSerializer, read by a Connect sink. */
    @Test
    void sinkReadsWhatTheSerdeWrote() {
        Map<String, Object> producerCfg = new HashMap<>(config(AvroConverter.class));
        producerCfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaAvroSerializer.class.getName());
        org.apache.avro.Schema avroSchema = new org.apache.avro.Schema.Parser().parse("""
                {"type":"record","name":"Payment","fields":[
                  {"name":"id","type":"string"},{"name":"iban","type":"string"},{"name":"amountCents","type":"long"}]}
                """);
        GenericRecord record = new GenericData.Record(avroSchema);
        record.put("id", "p-3");
        record.put("iban", "CH1234");
        record.put("amountCents", 7L);

        byte[] wire;
        try (EncryptingSerializer<Object> ser = new EncryptingSerializer<>()) {
            ser.configure(producerCfg, false);
            wire = ser.serialize(TOPIC, new RecordHeaders(), record);
        }

        Struct s = (Struct) converter(AvroConverter.class, Map.of()).toConnectData(TOPIC, wire).value();
        assertThat(s.getString("iban")).isEqualTo("CH1234");
        assertThat(s.getInt64("amountCents")).isEqualTo(7L);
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
