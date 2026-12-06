package org.apache.kafka.connect.converters.payloadcrypto.examples.streams;

import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.connect.converters.payloadcrypto.EncryptedSerde;
import org.apache.kafka.connect.converters.payloadcrypto.KeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.StaticKeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.ProcessedPayment;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Kafka Streams with encrypted values:
 * <pre>
 * payments.encrypted  (encrypted Avro)  ──decrypt──> PaymentProcessor ──encrypt──>  payments.processed.encrypted
 * </pre>
 * Reads what {@code ExampleProducer} in examples/producer-consumer writes.
 *
 * <p>Kafka Streams does not configure serdes passed to {@code Consumed.with} / {@code Produced.with}, so the
 * Avro serdes are configured here and wrapped in {@link EncryptedSerde} explicitly. Use encrypted serdes for
 * every topic and state store downstream of encrypted data: a plain serde would write plaintext back to Kafka.
 *
 * <pre>
 * BOOTSTRAP_SERVERS    default localhost:9092
 * SCHEMA_REGISTRY_URL  default http://localhost:8081
 * INPUT_TOPIC          default payments.encrypted
 * OUTPUT_TOPIC         default payments.processed.encrypted
 * PAYLOAD_KEYS_FILE    default ../producer-consumer/keys/demo.keys (public demo key)
 * </pre>
 */
public final class PaymentStreamsApp {

    private PaymentStreamsApp() {
    }

    /**
     * @param serdeConfig Schema Registry settings for the Avro serdes
     * @param keys        the client-held encryption keys
     */
    public static Topology topology(Map<String, Object> serdeConfig, KeyProvider keys, Clock clock,
                                    String inputTopic, String outputTopic) {
        Serde<Payment> payments = encrypted(serdeConfig, keys);
        Serde<ProcessedPayment> processed = encrypted(serdeConfig, keys);
        PaymentProcessor processor = new PaymentProcessor(clock);

        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(inputTopic, Consumed.with(Serdes.String(), payments))
                .mapValues(processor::process)
                .to(outputTopic, Produced.with(Serdes.String(), processed));
        return builder.build();
    }

    private static <T extends SpecificRecord> Serde<T> encrypted(Map<String, Object> serdeConfig, KeyProvider keys) {
        SpecificAvroSerde<T> avro = new SpecificAvroSerde<>();
        avro.configure(serdeConfig, false);
        return new EncryptedSerde<>(avro, keys);
    }

    /** Streams settings. A record that cannot be decrypted (wrong key, tampered) is logged and skipped. */
    public static Properties streamsConfig(String bootstrapServers, String applicationId) {
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        p.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class.getName());
        return p;
    }

    public static void main(String[] args) throws InterruptedException {
        Map<String, Object> serdeConfig = new HashMap<>();
        serdeConfig.put("schema.registry.url", env("SCHEMA_REGISTRY_URL", "http://localhost:8081"));

        StaticKeyProvider keys = new StaticKeyProvider();
        keys.configure(Map.of(PayloadEncryptionConfig.STATIC_KEYS_FILE,
                env("PAYLOAD_KEYS_FILE", "../producer-consumer/keys/demo.keys")));

        KafkaStreams streams = new KafkaStreams(
                topology(serdeConfig, keys, Clock.systemUTC(),
                        env("INPUT_TOPIC", "payments.encrypted"),
                        env("OUTPUT_TOPIC", "payments.processed.encrypted")),
                streamsConfig(env("BOOTSTRAP_SERVERS", "localhost:9092"), env("APPLICATION_ID", "payment-processor")));

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            stopped.countDown();
        }));
        streams.start();
        System.out.println("Payment processor running, Ctrl-C to stop.");
        stopped.await();
    }

    private static String env(String name, String defaultValue) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? defaultValue : v;
    }
}
