package org.apache.kafka.connect.converters.payloadcrypto.examples.streams;

import io.confluent.kafka.schemaregistry.testutil.MockSchemaRegistry;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer;
import org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadCipher;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.StaticKeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.ProcessedPayment;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** The topology end to end, without a broker: TopologyTestDriver plus Confluent's in-memory Schema Registry. */
class PaymentStreamsAppTest {

    private static final String IN = "payments.encrypted";
    private static final String OUT = "payments.processed.encrypted";

    private final String scope = "streams-" + UUID.randomUUID();
    private final String key = randomKey();
    private TopologyTestDriver driver;

    @BeforeEach
    void start() {
        Map<String, Object> serdeConfig = Map.of("schema.registry.url", "mock://" + scope);
        driver = new TopologyTestDriver(
                PaymentStreamsApp.topology(serdeConfig, StaticKeyProvider.single("k1", key),
                        Clock.fixed(Instant.ofEpochMilli(42), ZoneOffset.UTC), IN, OUT),
                PaymentStreamsApp.streamsConfig("dummy:9092", "test-app"));
    }

    @AfterEach
    void stop() {
        driver.close();
        MockSchemaRegistry.dropScope(scope);
    }

    @Test
    void decryptsProcessesAndReEncrypts() {
        input(key).pipeInput("p-1", payment("p-1", 2_000));

        // On the output topic: ciphertext only.
        TestOutputTopic<String, byte[]> raw = driver.createOutputTopic(OUT, new StringDeserializer(),
                new ByteArrayDeserializer());
        byte[] wire = raw.readValue();
        assertThat(PayloadCipher.isSealed(wire)).isTrue();
        assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("Max Muster");

        // With the key: the processed payment.
        ProcessedPayment p = decrypting().deserialize(OUT, wire);
        assertThat(p.getId()).isEqualTo("p-1");
        assertThat(p.getStatus()).isEqualTo("APPROVED");
        assertThat(p.getFeeCents()).isEqualTo(20);
        assertThat(p.getIbanLast4()).isEqualTo("2957");
        assertThat(p.getProcessedAt()).isEqualTo(42);
    }

    @Test
    void recordsEncryptedWithAnotherKeyAreSkippedNotFatal() {
        input(randomKey()).pipeInput("bad", payment("bad", 1_000));   // wrong key: logged and skipped
        input(key).pipeInput("good", payment("good", 9_000));

        TestOutputTopic<String, byte[]> raw = driver.createOutputTopic(OUT, new StringDeserializer(),
                new ByteArrayDeserializer());
        List<String> keys = raw.readKeysToList();
        assertThat(keys).containsExactly("good");
    }

    // ------------------------------------------------------------------------------------------------

    /** What the producing application does: Avro via Schema Registry, then encryption. */
    private TestInputTopic<String, Payment> input(String producerKey) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("schema.registry.url", "mock://" + scope);
        cfg.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaAvroSerializer.class.getName());
        cfg.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + producerKey);
        EncryptingSerializer<Payment> serializer = new EncryptingSerializer<>();
        serializer.configure(cfg, false);
        return driver.createInputTopic(IN, new StringSerializer(), serializer);
    }

    private DecryptingDeserializer<ProcessedPayment> decrypting() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("schema.registry.url", "mock://" + scope);
        cfg.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);
        cfg.put(PayloadEncryptionConfig.INNER_DESERIALIZER, KafkaAvroDeserializer.class.getName());
        cfg.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + key);
        DecryptingDeserializer<ProcessedPayment> d = new DecryptingDeserializer<>();
        d.configure(cfg, false);
        return d;
    }

    private static Payment payment(String id, long cents) {
        return Payment.newBuilder().setId(id).setIban("CH93 0076 2011 6238 5295 7").setHolder("Max Muster")
                .setAmountCents(cents).setCurrency("CHF").build();
    }

    private static String randomKey() {
        byte[] k = new byte[32];
        new SecureRandom().nextBytes(k);
        return Base64.getEncoder().encodeToString(k);
    }
}
