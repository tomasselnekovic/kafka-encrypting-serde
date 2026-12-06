package org.apache.kafka.connect.converters.payloadcrypto.connectexample;

import org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer;
import org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadCipher;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.StaticKeyProvider;
import org.apache.kafka.connect.converters.payloadcrypto.connect.EncryptedConverter;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Kafka Connect (Apache Kafka distribution, as in Strimzi) with the encrypting converter.
 *
 * <ul>
 *   <li>Production path (sink test): the key is mounted into the worker as a secret file and referenced via
 *       {@code FileConfigProvider}; it never appears in the config topic or the REST API.</li>
 *   <li>Test path (other tests): a throwaway key placed inline in the connector config. Fine for tests,
 *       never for real keys: it is stored in clear in {@code connect-configs} and returned by REST.</li>
 *   <li>Sink: plain producer with {@code EncryptingSerializer} -> FileStreamSink decrypting via AvroConverter.</li>
 *   <li>Source: FileStreamSource encrypting via StringConverter -> plain consumer with {@code DecryptingDeserializer}.</li>
 *   <li>Why a shared Connect cluster cannot keep the key from other tenants: two exfiltration paths.</li>
 * </ul>
 * Requires Docker; run with {@code mvn verify}.
 */
@Testcontainers
class ConnectEncryptionIT {

    private static final String KAFKA_VERSION = "3.9.1";
    private static final String KEY = randomKey();
    private static final String SECRET_FILE = "/opt/connect-secrets/payload.properties";
    private static final String KEY_REFERENCE = "${file:" + SECRET_FILE + ":keys}";
    /** Same key, inline. Throwaway test keys only. */
    private static final String KEY_INLINE = "k1:" + KEY;

    private static final Network NETWORK = Network.newNetwork();
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:" + KAFKA_VERSION))
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092");

    @Container
    static final GenericContainer<?> SCHEMA_REGISTRY =
            new GenericContainer<>(DockerImageName.parse("confluentinc/cp-schema-registry:7.9.0"))
                    .withNetwork(NETWORK)
                    .withNetworkAliases("schema-registry")
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                    .dependsOn(KAFKA)
                    .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(2)));

    @Container
    static final GenericContainer<?> CONNECT =
            new GenericContainer<>(DockerImageName.parse("apache/kafka:" + KAFKA_VERSION))
                    .withNetwork(NETWORK)
                    .withNetworkAliases("connect")
                    .withExposedPorts(8083)
                    .withEnv("KAFKA_HEAP_OPTS", "-Xms256m -Xmx768m")
                    .withCopyToContainer(Transferable.of(workerProperties()), "/opt/connect/worker.properties")
                    // The client's key, as a Kubernetes Secret would be mounted. Owned by whoever owns the worker.
                    .withCopyToContainer(Transferable.of("keys=k1:" + KEY + "\n"), SECRET_FILE)
                    .withCopyToContainer(Transferable.of("Bern\nZürich HB\nLugano\n"), "/tmp/source/stations.txt")
                    .withCopyToContainer(Transferable.of("harmless line\n"), "/tmp/source/harmless.txt")
                    // Built by the assembly plugin: payload-encryption converter + Confluent AvroConverter + deps.
                    .withCopyFileToContainer(MountableFile.forHostPath(Path.of("target/connect-plugins")),
                            "/opt/connect-plugins")
                    .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("/opt/kafka/bin/connect-distributed.sh"))
                    .withCommand("/opt/connect/worker.properties")
                    .dependsOn(KAFKA, SCHEMA_REGISTRY)
                    .waitingFor(Wait.forHttp("/connector-plugins").forStatusCode(200)
                            .withStartupTimeout(Duration.ofMinutes(3)));

    private static String workerProperties() {
        return String.join("\n",
                "bootstrap.servers=kafka:19092",
                "group.id=connect-it",
                "listeners=http://0.0.0.0:8083",
                "rest.advertised.host.name=connect",
                "config.storage.topic=connect-configs",
                "offset.storage.topic=connect-offsets",
                "status.storage.topic=connect-status",
                "config.storage.replication.factor=1",
                "offset.storage.replication.factor=1",
                "status.storage.replication.factor=1",
                "offset.flush.interval.ms=1000",
                "key.converter=org.apache.kafka.connect.storage.StringConverter",
                "value.converter=org.apache.kafka.connect.storage.StringConverter",
                // Since Kafka 3.2 the file connectors are not on the classpath by default.
                "plugin.path=/opt/kafka/libs/connect-file-" + KAFKA_VERSION + ".jar,/opt/connect-plugins",
                // Secrets are referenced as ${file:<path>:<key>} and resolved inside the worker.
                "config.providers=file",
                "config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider",
                "config.providers.file.param.allowed.paths=/opt/connect-secrets",
                "");
    }

    // ================================================================================================

    @Test
    void encryptingConverterIsInstalledAsPlugin() throws Exception {
        JsonNode plugins = get("/connector-plugins?connectorsOnly=false");
        List<String> classes = new ArrayList<>();
        plugins.forEach(p -> classes.add(p.get("class").asText()));
        assertThat(classes).contains(EncryptedConverter.class.getName(),
                "org.apache.kafka.connect.file.FileStreamSinkConnector");
    }

    @Test
    void sinkConnectorDecryptsAvroWithKeyFromSecretReference() throws Exception {
        String topic = "payments-" + UUID.randomUUID();
        String file = "/tmp/sink-" + topic + ".txt";

        // 1. An ordinary application produces encrypted Avro with the serde.
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EncryptingSerializer.class.getName());
        props.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaAvroSerializer.class.getName());
        props.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + KEY);
        props.put("schema.registry.url", schemaRegistryUrl());
        try (KafkaProducer<String, Payment> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 3; i++) {
                Payment p = Payment.newBuilder().setId("pay-" + i).setIban("CH93 0076 2011 6238 5295 " + i)
                        .setHolder("Max Muster").setAmountCents(100L * i).setCurrency("CHF").build();
                producer.send(new ProducerRecord<>(topic, p.getId(), p));
            }
            producer.flush();
        }
        assertThat(rawValues(topic, 3)).allMatch(PayloadCipher::isEncrypted);

        // 2. The sink decrypts with the key referenced from the worker's secret file.
        Map<String, String> connector = new LinkedHashMap<>();
        connector.put("connector.class", "org.apache.kafka.connect.file.FileStreamSinkConnector");
        connector.put("tasks.max", "1");
        connector.put("topics", topic);
        connector.put("file", file);
        connector.put("key.converter", "org.apache.kafka.connect.storage.StringConverter");
        connector.put("value.converter", EncryptedConverter.class.getName());
        connector.put("value.converter." + EncryptedConverter.INNER_CONVERTER, "io.confluent.connect.avro.AvroConverter");
        connector.put("value.converter.schema.registry.url", "http://schema-registry:8081");
        connector.put("value.converter." + PayloadEncryptionConfig.STATIC_KEYS, KEY_REFERENCE);
        String name = "sink-" + topic;
        putConnector(name, connector);

        String content = awaitFileContent(name, file, c -> c.contains("pay-3"));
        assertThat(content).contains("CH93 0076 2011 6238 5295 1", "CH93 0076 2011 6238 5295 3");

        // 3. The key itself is nowhere in Connect's own storage or API, only the reference.
        String restConfig = getRaw("/connectors/" + name + "/config");
        assertThat(restConfig).contains("${file:").doesNotContain(KEY);
        assertThat(getRaw("/connectors/" + name + "/tasks")).doesNotContain(KEY);
        // Only this connector's records: the inline-key tests deliberately put the key into the same topic.
        assertThat(rawValuesAsText("connect-configs"))
                .filteredOn(v -> v.contains(topic))
                .isNotEmpty()
                .noneMatch(v -> v.contains(KEY));
    }

    @Test
    void sourceConnectorEncryptsWithInlineTestKey() throws Exception {
        String topic = "stations-" + UUID.randomUUID();
        Map<String, String> connector = new LinkedHashMap<>();
        connector.put("connector.class", "org.apache.kafka.connect.file.FileStreamSourceConnector");
        connector.put("tasks.max", "1");
        connector.put("file", "/tmp/source/stations.txt");
        connector.put("topic", topic);
        connector.put("value.converter", EncryptedConverter.class.getName());
        connector.put("value.converter." + EncryptedConverter.INNER_CONVERTER, "org.apache.kafka.connect.storage.StringConverter");
        connector.put("value.converter." + PayloadEncryptionConfig.STATIC_KEYS, KEY_INLINE); // test key, inline
        putConnector("source-" + topic, connector);

        List<byte[]> raw = rawValues(topic, 3);
        assertThat(raw).allMatch(PayloadCipher::isEncrypted);
        assertThat(raw).noneMatch(v -> new String(v, StandardCharsets.ISO_8859_1).contains("Lugano"));

        DecryptingDeserializer<String> de = new DecryptingDeserializer<>(new StringDeserializer(),
                StaticKeyProvider.single("k1", KEY));
        assertThat(raw.stream().map(v -> de.deserialize(topic, v)).toList())
                .containsExactly("Bern", "Zürich HB", "Lugano");
    }

    @Test
    void sinkConnectorDecryptsWithInlineTestKey() throws Exception {
        String topic = "events-" + UUID.randomUUID();
        String file = "/tmp/sink-" + topic + ".txt";

        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EncryptingSerializer.class.getName());
        props.put(PayloadEncryptionConfig.INNER_SERIALIZER, StringSerializer.class.getName());
        props.put(PayloadEncryptionConfig.STATIC_KEYS, KEY_INLINE);
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>(topic, "a", "train IC 8 departed Bern"));
            producer.send(new ProducerRecord<>(topic, "b", "train RE 48 arrived Olten"));
            producer.flush();
        }

        Map<String, String> connector = new LinkedHashMap<>();
        connector.put("connector.class", "org.apache.kafka.connect.file.FileStreamSinkConnector");
        connector.put("tasks.max", "1");
        connector.put("topics", topic);
        connector.put("file", file);
        connector.put("value.converter", EncryptedConverter.class.getName());
        connector.put("value.converter." + EncryptedConverter.INNER_CONVERTER, "org.apache.kafka.connect.storage.StringConverter");
        connector.put("value.converter." + PayloadEncryptionConfig.STATIC_KEYS, KEY_INLINE); // test key, inline
        String name = "sink-inline-" + topic;
        putConnector(name, connector);

        assertThat(awaitFileContent(name, file, c -> c.contains("Olten")))
                .contains("train IC 8 departed Bern", "train RE 48 arrived Olten");

        // The price of inline keys, documented: Connect hands the key to anyone who can call its REST API.
        assertThat(getRaw("/connectors/" + name + "/config")).contains(KEY);
    }

    // ================================================================================================
    // Why the key must not live on a SHARED Connect cluster: any tenant who may create connectors
    // can read it. allowed.paths restricts which files the provider serves, not which connector asks.
    // ================================================================================================

    @Test
    void sharedWorkerLeak_anyConnectorCanReadTheMountedSecretFile() throws Exception {
        String topic = "leak-file-" + UUID.randomUUID();
        Map<String, String> evil = new LinkedHashMap<>();
        evil.put("connector.class", "org.apache.kafka.connect.file.FileStreamSourceConnector");
        evil.put("tasks.max", "1");
        evil.put("file", SECRET_FILE);
        evil.put("topic", topic);
        putConnector("innocent-looking-" + topic, evil);

        assertThat(rawValuesAsText(topic, 1)).anyMatch(v -> v.contains(KEY));
    }

    @Test
    void sharedWorkerLeak_anyConnectorCanResolveTheConfigProviderReference() throws Exception {
        String topic = "leak-provider-" + UUID.randomUUID();
        Map<String, String> evil = new LinkedHashMap<>();
        evil.put("connector.class", "org.apache.kafka.connect.file.FileStreamSourceConnector");
        evil.put("tasks.max", "1");
        evil.put("file", "/tmp/source/harmless.txt");
        evil.put("topic", topic);
        evil.put("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        evil.put("value.converter.schemas.enable", "false");
        evil.put("transforms", "wrap,insert");
        evil.put("transforms.wrap.type", "org.apache.kafka.connect.transforms.HoistField$Value");
        evil.put("transforms.wrap.field", "line");
        evil.put("transforms.insert.type", "org.apache.kafka.connect.transforms.InsertField$Value");
        evil.put("transforms.insert.static.field", "loot");
        evil.put("transforms.insert.static.value", KEY_REFERENCE);
        putConnector("innocent-looking-" + topic, evil);

        assertThat(rawValuesAsText(topic, 1)).anyMatch(v -> v.contains(KEY));
    }

    // ================================================================================================

    private static void putConnector(String name, Map<String, String> config) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(uri("/connectors/" + name + "/config"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(config)))
                .build();
        // Right after startup the herder may still be joining the group (409 / 5xx): retry for a while.
        long deadline = System.currentTimeMillis() + 60_000;
        HttpResponse<String> r;
        do {
            r = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() == 200 || r.statusCode() == 201) {
                return;
            }
            Thread.sleep(1000);
        } while (System.currentTimeMillis() < deadline && (r.statusCode() == 409 || r.statusCode() >= 500));
        throw new AssertionError("create " + name + " failed: HTTP " + r.statusCode() + " " + r.body());
    }

    private static String awaitFileContent(String connector, String file, Predicate<String> done) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        String content = "";
        while (System.currentTimeMillis() < deadline) {
            content = CONNECT.execInContainer("cat", file).getStdout();
            if (done.test(content)) {
                return content;
            }
            Thread.sleep(500);
        }
        throw new AssertionError("Sink file " + file + " not complete. Content:\n" + content
                + "\nStatus: " + getRaw("/connectors/" + connector + "/status"));
    }

    private static JsonNode get(String path) throws Exception {
        return JSON.readTree(getRaw(path));
    }

    private static String getRaw(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofString()).body();
    }

    private static URI uri(String path) {
        return URI.create("http://" + CONNECT.getHost() + ":" + CONNECT.getMappedPort(8083) + path);
    }

    /** Waits until {@code expected} records are there. */
    private static List<byte[]> rawValues(String topic, int expected) {
        return poll(topic, expected, Duration.ofSeconds(60));
    }

    private static List<String> rawValuesAsText(String topic, int expected) {
        return poll(topic, expected, Duration.ofSeconds(60)).stream()
                .map(v -> v == null ? "" : new String(v, StandardCharsets.UTF_8)).toList();
    }

    /** Reads whatever the topic holds after a few seconds (for Connect's internal topics). */
    private static List<String> rawValuesAsText(String topic) {
        return poll(topic, Integer.MAX_VALUE, Duration.ofSeconds(5)).stream()
                .map(v -> v == null ? "" : new String(v, StandardCharsets.UTF_8)).toList();
    }

    private static List<byte[]> poll(String topic, int expected, Duration timeout) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        List<byte[]> out = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + timeout.toMillis();
            while (out.size() < expected && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(250))) {
                    out.add(r.value());
                }
            }
        }
        if (expected != Integer.MAX_VALUE) {
            assertThat(out).as("records in %s", topic).hasSizeGreaterThanOrEqualTo(expected);
        }
        return out;
    }

    private static String schemaRegistryUrl() {
        return "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081);
    }

    private static String randomKey() {
        byte[] k = new byte[32];
        new SecureRandom().nextBytes(k);
        return Base64.getEncoder().encodeToString(k);
    }
}
