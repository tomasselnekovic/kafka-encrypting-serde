package org.apache.kafka.connect.converters.payloadcrypto;

import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaJsonDeserializer;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Vendor serdes are configured purely through class names, exactly like a producer/consumer would
 * do it. Nothing in the vendor code is touched; Schema Registry is Confluent's in-memory mock.
 */
class ThirdPartySerdesTest {

    private static final String TOPIC = "payments";

    private static final Schema PAYMENT_SCHEMA = new Schema.Parser().parse("""
            {"type":"record","name":"Payment","namespace":"test",
             "fields":[{"name":"id","type":"string"},
                       {"name":"iban","type":"string"},
                       {"name":"amountCents","type":"long"}]}
            """);

    private final String scope = "e2e-" + UUID.randomUUID();
    private final String keyBase64 = TestKeys.randomBase64();

    @AfterEach
    void dropRegistry() {
        MockSchemaRegistry.dropScope(scope);
    }

    private Map<String, Object> config(Class<?> innerSerializer, Class<?> innerDeserializer) {
        Map<String, Object> c = new HashMap<>();
        c.put("schema.registry.url", "mock://" + scope);
        c.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + keyBase64);
        c.put(PayloadEncryptionConfig.INNER_SERIALIZER, innerSerializer.getName());
        c.put(PayloadEncryptionConfig.INNER_DESERIALIZER, innerDeserializer.getName());
        return c;
    }

    // ---------------------------------------------------------------- Avro + Schema Registry

    @Test
    void confluentAvroWithSchemaRegistry() throws Exception {
        Map<String, Object> cfg = config(KafkaAvroSerializer.class, KafkaAvroDeserializer.class);
        cfg.put(PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, false);
        GenericRecord payment = payment("p-1", "CH9300762011623852957", 12_345);

        byte[] wire;
        try (EncryptingSerializer<Object> ser = new EncryptingSerializer<>()) {
            ser.configure(cfg, false);
            wire = ser.serialize(TOPIC, new RecordHeaders(), payment);
        }

        // 1. The broker only sees ciphertext.
        assertThat(PayloadCipher.isEncrypted(wire)).isTrue();
        assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("CH9300762011623852957");

        // 2. Schema Registry still did its job: the inner serializer registered the schema.
        SchemaRegistryClient registry = MockSchemaRegistry.getClientForScope(scope);
        assertThat(registry.getAllSubjects()).contains(TOPIC + "-value");

        // 3. Under the encryption sits the untouched Confluent wire format (magic 0x00 + schema id).
        byte[] inner = new DecryptingDeserializer<>(new ByteArrayDeserializer(),
                StaticKeyProvider.single("k1", keyBase64)).deserialize(TOPIC, wire);
        assertThat(inner[0]).isZero();

        // 4. The decrypting deserializer gives back the record.
        try (DecryptingDeserializer<Object> de = new DecryptingDeserializer<>()) {
            de.configure(cfg, false);
            GenericRecord back = (GenericRecord) de.deserialize(TOPIC, new RecordHeaders(), wire);
            assertThat(back).isEqualTo(payment);
        }

        // 5. A plain Confluent deserializer (e.g. a platform tool) cannot read it.
        try (KafkaAvroDeserializer plain = new KafkaAvroDeserializer()) {
            plain.configure(Map.of("schema.registry.url", "mock://" + scope), false);
            assertThatThrownBy(() -> plain.deserialize(TOPIC, wire)).isInstanceOf(SerializationException.class);
        }
    }

    @Test
    void confluentAvroWithCleartextSchemaId() throws Exception {
        Map<String, Object> cfg = config(KafkaAvroSerializer.class, KafkaAvroDeserializer.class);
        cfg.put(PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, true);
        GenericRecord payment = payment("p-9", "CH9300762011623852957", 1);

        try (EncryptingSerializer<Object> ser = new EncryptingSerializer<>();
             DecryptingDeserializer<Object> de = new DecryptingDeserializer<>()) {
            ser.configure(cfg, false);
            de.configure(cfg, false);
            byte[] wire = ser.serialize(TOPIC, new RecordHeaders(), payment);

            // Confluent prefix in clear: tools can read the schema id ...
            int registeredId = MockSchemaRegistry.getClientForScope(scope)
                    .getLatestSchemaMetadata(TOPIC + "-value").getId();
            assertThat(wire[0]).isZero();
            assertThat(ByteBuffer.wrap(wire, 1, 4).getInt()).isEqualTo(registeredId);
            assertThat(PayloadCipher.hasCleartextSchemaId(wire)).isTrue();
            // ... but the body is encrypted
            assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("CH9300762011623852957");
            assertThat(de.deserialize(TOPIC, new RecordHeaders(), wire)).isEqualTo(payment);

            // A plain Confluent deserializer resolves the schema, then fails on the encrypted body.
            try (KafkaAvroDeserializer plain = new KafkaAvroDeserializer()) {
                plain.configure(Map.of("schema.registry.url", "mock://" + scope), false);
                assertThatThrownBy(() -> plain.deserialize(TOPIC, wire)).isInstanceOf(SerializationException.class);
            }
        }
    }

    // ---------------------------------------------------------------- JSON Schema + Schema Registry

    @Test
    void confluentJsonSchemaWithSchemaRegistry() throws Exception {
        Map<String, Object> cfg = config(KafkaJsonSchemaSerializer.class, KafkaJsonSchemaDeserializer.class);
        cfg.put("json.value.type", TrainPosition.class.getName());
        cfg.put(PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, false);
        TrainPosition pos = new TrainPosition("IC 8", 47.2593, 8.5974);

        try (EncryptingSerializer<TrainPosition> ser = new EncryptingSerializer<>();
             DecryptingDeserializer<TrainPosition> de = new DecryptingDeserializer<>()) {
            ser.configure(cfg, false);
            de.configure(cfg, false);
            byte[] wire = ser.serialize(TOPIC, new RecordHeaders(), pos);

            assertThat(PayloadCipher.isEncrypted(wire)).isTrue();
            assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("IC 8");
            assertThat(MockSchemaRegistry.getClientForScope(scope).getAllSubjects()).contains(TOPIC + "-value");
            assertThat(de.deserialize(TOPIC, new RecordHeaders(), wire)).isEqualTo(pos);
        }
    }

    // ---------------------------------------------------------------- JSON without registry

    @Test
    void confluentPlainJson() {
        Map<String, Object> cfg = config(KafkaJsonSerializer.class, KafkaJsonDeserializer.class);
        cfg.put("json.value.type", TrainPosition.class.getName());
        TrainPosition pos = new TrainPosition("S 8", 47.2669, 8.5974);

        try (EncryptingSerializer<TrainPosition> ser = new EncryptingSerializer<>();
             DecryptingDeserializer<TrainPosition> de = new DecryptingDeserializer<>()) {
            ser.configure(cfg, false);
            de.configure(cfg, false);
            byte[] wire = ser.serialize(TOPIC, new RecordHeaders(), pos);
            assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("trainNumber");
            assertThat(de.deserialize(TOPIC, new RecordHeaders(), wire)).isEqualTo(pos);
        }
    }

    // ---------------------------------------------------------------- Avro without registry

    @Test
    void rawAvroSerdeWithoutRegistry() {
        Map<String, Object> cfg = config(RawAvroSerializer.class, RawAvroDeserializer.class);
        GenericRecord payment = payment("p-2", "CH5604835012345678009", 99);

        try (EncryptingSerializer<GenericRecord> ser = new EncryptingSerializer<>();
             DecryptingDeserializer<GenericRecord> de = new DecryptingDeserializer<>()) {
            ser.configure(cfg, false);
            de.configure(cfg, false);
            byte[] wire = ser.serialize(TOPIC, new RecordHeaders(), payment);
            assertThat(de.deserialize(TOPIC, new RecordHeaders(), wire)).isEqualTo(payment);
        }
    }

    // ---------------------------------------------------------------- headers written by the vendor serde

    @Test
    void headersWrittenByTheInnerSerializerArePreserved() {
        Map<String, Object> cfg = config(HeaderWritingSerializer.class, HeaderReadingDeserializer.class);
        Headers headers = new RecordHeaders();

        try (EncryptingSerializer<String> ser = new EncryptingSerializer<>();
             DecryptingDeserializer<String> de = new DecryptingDeserializer<>()) {
            ser.configure(cfg, false);
            de.configure(cfg, false);
            byte[] wire = ser.serialize(TOPIC, headers, "payload");

            Header schemaHeader = headers.lastHeader(HeaderWritingSerializer.HEADER);
            assertThat(schemaHeader).isNotNull();
            assertThat(de.deserialize(TOPIC, headers, wire)).isEqualTo("payload");
            // Without the header the vendor deserializer refuses: proof that headers reached it.
            assertThatThrownBy(() -> de.deserialize(TOPIC, new RecordHeaders(), wire))
                    .hasMessageContaining("missing header");
        }
    }

    // ---------------------------------------------------------------- helpers

    private static GenericRecord payment(String id, String iban, long cents) {
        GenericRecord r = new GenericData.Record(PAYMENT_SCHEMA);
        r.put("id", id);
        r.put("iban", iban);
        r.put("amountCents", cents);
        return r;
    }

    /** POJO for the JSON serdes. Public no-arg constructor and accessors for Jackson. */
    public static class TrainPosition {
        private String trainNumber;
        private double lat;
        private double lon;

        public TrainPosition() {
        }

        public TrainPosition(String trainNumber, double lat, double lon) {
            this.trainNumber = trainNumber;
            this.lat = lat;
            this.lon = lon;
        }

        public String getTrainNumber() {
            return trainNumber;
        }

        public void setTrainNumber(String trainNumber) {
            this.trainNumber = trainNumber;
        }

        public double getLat() {
            return lat;
        }

        public void setLat(double lat) {
            this.lat = lat;
        }

        public double getLon() {
            return lon;
        }

        public void setLon(double lon) {
            this.lon = lon;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof TrainPosition t && Objects.equals(trainNumber, t.trainNumber)
                    && lat == t.lat && lon == t.lon;
        }

        @Override
        public int hashCode() {
            return Objects.hash(trainNumber, lat, lon);
        }
    }

    /** A "vendor" Avro serializer without Schema Registry: plain Avro binary, schema known to both sides. */
    public static class RawAvroSerializer implements Serializer<GenericRecord> {
        @Override
        public byte[] serialize(String topic, GenericRecord data) {
            if (data == null) {
                return null;
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
            try {
                new GenericDatumWriter<GenericRecord>(data.getSchema()).write(data, enc);
                enc.flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return out.toByteArray();
        }
    }

    public static class RawAvroDeserializer implements Deserializer<GenericRecord> {
        @Override
        public GenericRecord deserialize(String topic, byte[] data) {
            if (data == null) {
                return null;
            }
            BinaryDecoder dec = DecoderFactory.get().binaryDecoder(data, null);
            try {
                return new GenericDatumReader<GenericRecord>(PAYMENT_SCHEMA).read(null, dec);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** A "vendor" serde that communicates through record headers, like header-based schema ids. */
    public static class HeaderWritingSerializer implements Serializer<String> {
        static final String HEADER = "vendor.schema.id";

        @Override
        public byte[] serialize(String topic, String data) {
            throw new IllegalStateException("header-less path must not be used by the producer");
        }

        @Override
        public byte[] serialize(String topic, Headers headers, String data) {
            headers.add(HEADER, "42".getBytes(StandardCharsets.UTF_8));
            return data.getBytes(StandardCharsets.UTF_8);
        }
    }

    public static class HeaderReadingDeserializer implements Deserializer<String> {
        @Override
        public String deserialize(String topic, byte[] data) {
            throw new IllegalStateException("header-less path must not be used by the consumer");
        }

        @Override
        public String deserialize(String topic, Headers headers, byte[] data) {
            if (headers.lastHeader(HeaderWritingSerializer.HEADER) == null) {
                throw new SerializationException("missing header " + HeaderWritingSerializer.HEADER);
            }
            return new String(data, StandardCharsets.UTF_8);
        }
    }
}
