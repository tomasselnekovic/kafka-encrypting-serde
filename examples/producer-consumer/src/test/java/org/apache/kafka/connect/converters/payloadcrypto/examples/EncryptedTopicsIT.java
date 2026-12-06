package org.apache.kafka.connect.converters.payloadcrypto.examples;

import org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer;
import org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadCipher;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import org.apache.kafka.connect.converters.payloadcrypto.examples.json.TrainPosition;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import io.confluent.kafka.serializers.KafkaJsonDeserializer;
import io.confluent.kafka.serializers.KafkaJsonSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end against a real broker and a real Confluent Schema Registry (Testcontainers).
 * Requires Docker. Run with {@code mvn verify}.
 */
@Testcontainers
class EncryptedTopicsIT {

    private static final Network NETWORK = Network.newNetwork();

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.1"))
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");

    @Container
    static final GenericContainer<?> SCHEMA_REGISTRY =
            new GenericContainer<>(DockerImageName.parse("confluentinc/cp-schema-registry:7.9.0"))
                    .withNetwork(NETWORK)
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                    .dependsOn(KAFKA)
                    .waitingFor(Wait.forHttp("/subjects").forStatusCode(200)
                            .withStartupTimeout(Duration.ofMinutes(2)));

    private static final String KEY_K1 = randomKey();
    private static final String KEY_K2 = randomKey();

    // ------------------------------------------------------------------------------------------------

    @Test
    void stringPayload() {
        String topic = topic("strings");
        Map<String, Object> cfg = keys("k1:" + KEY_K1, null);
        cfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, StringSerializer.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, StringDeserializer.class.getName());

        produce(topic, cfg, List.of("Zürich HB", "Bern", "Lugano"));

        assertThat(consume(topic, cfg, 3)).containsExactly("Zürich HB", "Bern", "Lugano");
        assertBrokerSeesOnlyCiphertext(topic, 3, "Zürich HB");
    }

    @Test
    void avroSpecificRecordThroughSchemaRegistry() throws Exception {
        String topic = topic("payments");
        Map<String, Object> cfg = keys("k1:" + KEY_K1, null);
        cfg.put("schema.registry.url", schemaRegistryUrl());
        cfg.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        cfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaAvroSerializer.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, KafkaAvroDeserializer.class.getName());

        List<Payment> payments = List.of(payment(1), payment(2));
        produce(topic, cfg, payments);

        assertThat(consume(topic, cfg, 2)).containsExactlyElementsOf(payments);
        List<byte[]> raw = assertBrokerSeesOnlyCiphertext(topic, 2, "CH93 0076");

        // The schema was registered by the untouched Confluent serializer.
        assertThat(new CachedSchemaRegistryClient(schemaRegistryUrl(), 10).getAllSubjects())
                .contains(topic + "-value");

        // A plain Confluent deserializer (any tool without the key) cannot read the record.
        try (KafkaAvroDeserializer plain = new KafkaAvroDeserializer()) {
            plain.configure(Map.of("schema.registry.url", schemaRegistryUrl()), false);
            assertThatThrownBy(() -> plain.deserialize(topic, raw.get(0))).isInstanceOf(SerializationException.class);
        }
    }

    @Test
    void avroWithCleartextSchemaId() throws Exception {
        String topic = topic("payments-cleartext-id");
        Map<String, Object> cfg = keys("k1:" + KEY_K1, null);
        cfg.put("schema.registry.url", schemaRegistryUrl());
        cfg.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        cfg.put(PayloadEncryptionConfig.CLEARTEXT_SCHEMA_ID, true);
        cfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaAvroSerializer.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, KafkaAvroDeserializer.class.getName());

        List<Payment> payments = List.of(payment(7), payment(8));
        produce(topic, cfg, payments);
        assertThat(consume(topic, cfg, 2)).containsExactlyElementsOf(payments);

        int registeredId = new CachedSchemaRegistryClient(schemaRegistryUrl(), 10)
                .getLatestSchemaMetadata(topic + "-value").getId();
        for (byte[] v : rawValues(topic, 2)) {
            assertThat(v[0]).isZero();
            assertThat(java.nio.ByteBuffer.wrap(v, 1, 4).getInt()).isEqualTo(registeredId);
            assertThat(PayloadCipher.hasCleartextSchemaId(v)).isTrue();
            assertThat(new String(v, StandardCharsets.ISO_8859_1)).doesNotContain("CH93 0076");
        }
    }

    @Test
    void jsonSchemaThroughSchemaRegistry() throws Exception {
        String topic = topic("positions-jsonschema");
        Map<String, Object> cfg = keys("k1:" + KEY_K1, null);
        cfg.put("schema.registry.url", schemaRegistryUrl());
        cfg.put("json.value.type", TrainPosition.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaJsonSchemaSerializer.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, KafkaJsonSchemaDeserializer.class.getName());

        List<TrainPosition> positions = List.of(new TrainPosition("IC 8", 46.9480, 7.4474),
                new TrainPosition("RE 48", 47.2593, 8.5974));
        produce(topic, cfg, positions);

        assertThat(consume(topic, cfg, 2)).containsExactlyElementsOf(positions);
        assertBrokerSeesOnlyCiphertext(topic, 2, "trainNumber");
        assertThat(new CachedSchemaRegistryClient(schemaRegistryUrl(), 10).getAllSubjects())
                .contains(topic + "-value");
    }

    @Test
    void plainJsonWithoutRegistry() {
        String topic = topic("positions-json");
        Map<String, Object> cfg = keys("k1:" + KEY_K1, null);
        cfg.put("json.value.type", TrainPosition.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaJsonSerializer.class.getName());
        cfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, KafkaJsonDeserializer.class.getName());

        TrainPosition pos = new TrainPosition("S 8", 47.2669, 8.5974);
        produce(topic, cfg, List.of(pos));

        assertThat(consume(topic, cfg, 1)).containsExactly(pos);
        assertBrokerSeesOnlyCiphertext(topic, 1, "S 8");
    }

    @Test
    void consumerWithAnotherKeyCannotRead() {
        String topic = topic("wrong-key");
        Map<String, Object> producerCfg = keys("k1:" + KEY_K1, null);
        producerCfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, StringSerializer.class.getName());
        produce(topic, producerCfg, List.of("secret"));

        // Same key id, different material: authentication fails.
        Map<String, Object> attackerCfg = keys("k1:" + KEY_K2, null);
        attackerCfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, StringDeserializer.class.getName());
        assertThatThrownBy(() -> consume(topic, attackerCfg, 1))
                .isInstanceOf(RecordDeserializationException.class)
                .hasRootCauseInstanceOf(javax.crypto.AEADBadTagException.class);
    }

    @Test
    void keyRotationKeepsHistoryReadable() {
        String topic = topic("rotation");
        Map<String, Object> before = keys("k1:" + KEY_K1, null);
        before.put(PayloadEncryptionConfig.INNER_SERIALIZER, StringSerializer.class.getName());
        produce(topic, before, List.of("old-1", "old-2"));

        Map<String, Object> after = keys("k1:" + KEY_K1 + ",k2:" + KEY_K2, "k2");
        after.put(PayloadEncryptionConfig.INNER_SERIALIZER, StringSerializer.class.getName());
        after.put(PayloadEncryptionConfig.INNER_DESERIALIZER, StringDeserializer.class.getName());
        produce(topic, after, List.of("new-1"));

        assertThat(consume(topic, after, 3)).containsExactly("old-1", "old-2", "new-1");

        List<byte[]> raw = rawValues(topic, 3);
        assertThat(keyIdOf(raw.get(0))).isEqualTo("k1");
        assertThat(keyIdOf(raw.get(2))).isEqualTo("k2");
    }

    // ------------------------------------------------------------------------------------------------

    private static <V> void produce(String topic, Map<String, Object> cfg, List<V> values) {
        Map<String, Object> props = new HashMap<>(cfg);
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EncryptingSerializer.class.getName());
        try (KafkaProducer<String, V> producer = new KafkaProducer<>(props)) {
            int i = 0;
            for (V v : values) {
                producer.send(new ProducerRecord<>(topic, "key-" + i++, v));
            }
            producer.flush();
        }
    }

    private static <V> List<V> consume(String topic, Map<String, Object> cfg, int expected) {
        Map<String, Object> props = new HashMap<>(cfg);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, DecryptingDeserializer.class.getName());
        List<V> out = new ArrayList<>();
        for (ConsumerRecord<String, V> r : EncryptedTopicsIT.<V>pollRecords(topic, props, expected)) {
            out.add(r.value());
        }
        return out;
    }

    private static List<byte[]> rawValues(String topic, int expected) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<byte[]> out = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> r : EncryptedTopicsIT.<byte[]>pollRecords(topic, props, expected)) {
            out.add(r.value());
        }
        return out;
    }

    private static <V> List<ConsumerRecord<String, V>> pollRecords(String topic, Map<String, Object> props, int expected) {
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, V>> out = new ArrayList<>();
        try (KafkaConsumer<String, V> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 30_000;
            while (out.size() < expected && System.currentTimeMillis() < deadline) {
                consumer.poll(Duration.ofMillis(250)).forEach(out::add);
            }
        }
        assertThat(out).as("records consumed from %s", topic).hasSize(expected);
        return out;
    }

    /** What the broker stores: magic bytes up front and no trace of the plaintext. */
    private static List<byte[]> assertBrokerSeesOnlyCiphertext(String topic, int expected, String plaintextMarker) {
        List<byte[]> raw = rawValues(topic, expected);
        for (byte[] v : raw) {
            assertThat(PayloadCipher.isEncrypted(v)).isTrue();
            assertThat(new String(v, StandardCharsets.ISO_8859_1)).doesNotContain(plaintextMarker);
        }
        return raw;
    }

    private static String keyIdOf(byte[] encrypted) {
        return new String(encrypted, 5, encrypted[4], StandardCharsets.US_ASCII);
    }

    private static Map<String, Object> keys(String keys, String activeKeyId) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(PayloadEncryptionConfig.STATIC_KEYS, keys);
        if (activeKeyId != null) {
            cfg.put(PayloadEncryptionConfig.STATIC_ACTIVE_KEY_ID, activeKeyId);
        }
        return cfg;
    }

    private static String schemaRegistryUrl() {
        return "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081);
    }

    private static String topic(String name) {
        return name + "-" + UUID.randomUUID();
    }

    private static Payment payment(int i) {
        return Payment.newBuilder()
                .setId("pay-" + i)
                .setIban("CH93 0076 2011 6238 5295 " + i)
                .setHolder("Max Muster")
                .setAmountCents(100L * i)
                .setCurrency("CHF")
                .build();
    }

    private static String randomKey() {
        byte[] k = new byte[32];
        new SecureRandom().nextBytes(k);
        return Base64.getEncoder().encodeToString(k);
    }
}
