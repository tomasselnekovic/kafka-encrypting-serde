package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.utils.Bytes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Every serde that ships with kafka-clients works unchanged behind the wrapper. */
class KafkaBuiltInSerdesTest {

    private static final String TOPIC = "builtins";
    private final StaticKeyProvider keys = TestKeys.single("k1");

    static Stream<Arguments> serdes() {
        return Stream.of(
                Arguments.of("String", Serdes.String(), "Grüezi from Olten ✓"),
                Arguments.of("ByteArray", Serdes.ByteArray(), new byte[] {0, 1, 2, (byte) 0xC3, 0x28}),
                Arguments.of("ByteBuffer", Serdes.ByteBuffer(), ByteBuffer.wrap(new byte[] {9, 8, 7})),
                Arguments.of("Bytes", Serdes.Bytes(), Bytes.wrap("bytes".getBytes(StandardCharsets.UTF_8))),
                Arguments.of("Long", Serdes.Long(), Long.MIN_VALUE),
                Arguments.of("Integer", Serdes.Integer(), 42),
                Arguments.of("Short", Serdes.Short(), (short) -7),
                Arguments.of("Float", Serdes.Float(), 3.14f),
                Arguments.of("Double", Serdes.Double(), Math.E),
                Arguments.of("UUID", Serdes.UUID(), UUID.randomUUID()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("serdes")
    @SuppressWarnings({"unchecked", "rawtypes"})
    void roundTripThroughEncryptedSerde(String name, Serde serde, Object value) {
        Serde<Object> encrypted = new EncryptedSerde<>(serde, keys);
        byte[] onTheWire = encrypted.serializer().serialize(TOPIC, new RecordHeaders(), value);

        assertThat(PayloadCipher.isEncrypted(onTheWire)).isTrue();
        assertThat(encrypted.deserializer().deserialize(TOPIC, new RecordHeaders(), onTheWire)).isEqualTo(value);
        // The plain (inner) deserializer cannot make sense of the bytes on the wire.
        assertThat(onTheWire).isNotEqualTo(serde.serializer().serialize(TOPIC, value));
    }

    @Test
    void voidSerdeStaysNull() {
        Serde<Void> encrypted = new EncryptedSerde<>(Serdes.Void(), keys);
        assertThat(encrypted.serializer().serialize(TOPIC, null)).isNull();
        assertThat(encrypted.deserializer().deserialize(TOPIC, null)).isNull();
    }

    @Test
    void configDrivenLikeAProducerAndConsumer() {
        String key = TestKeys.randomBase64();
        Map<String, Object> props = new HashMap<>();
        props.put(PayloadEncryptionConfig.STATIC_KEYS, "k1:" + key);
        props.put(PayloadEncryptionConfig.INNER_SERIALIZER, StringSerializer.class.getName());
        props.put(PayloadEncryptionConfig.INNER_DESERIALIZER, StringDeserializer.class); // Class objects work too

        try (EncryptingSerializer<String> ser = new EncryptingSerializer<>();
             DecryptingDeserializer<String> de = new DecryptingDeserializer<>()) {
            ser.configure(props, false);
            de.configure(props, false);
            byte[] wire = ser.serialize(TOPIC, new RecordHeaders(), "hello");
            assertThat(de.deserialize(TOPIC, new RecordHeaders(), wire)).isEqualTo("hello");
            assertThat(new String(wire, StandardCharsets.ISO_8859_1)).doesNotContain("hello");
        }
    }

    @Test
    void tombstonesStayTombstones() {
        Serde<String> encrypted = new EncryptedSerde<>(Serdes.String(), keys);
        assertThat(encrypted.serializer().serialize(TOPIC, new RecordHeaders(), null)).isNull();
        assertThat(encrypted.deserializer().deserialize(TOPIC, new RecordHeaders(), (byte[]) null)).isNull();
    }

    @Test
    void refusesToBeAKeySerializer() {
        EncryptingSerializer<String> ser = new EncryptingSerializer<>(new StringSerializer(), keys);
        assertThatThrownBy(() -> ser.configure(Map.of(), true)).isInstanceOf(ConfigException.class);
        DecryptingDeserializer<String> de = new DecryptingDeserializer<>(new StringDeserializer(), keys);
        assertThatThrownBy(() -> de.configure(Map.of(), true)).isInstanceOf(ConfigException.class);
    }

    @Test
    void plaintextIsRejectedUnlessMigrationModeIsOn() {
        byte[] plain = "legacy".getBytes(StandardCharsets.UTF_8);
        DecryptingDeserializer<String> strict = new DecryptingDeserializer<>(new StringDeserializer(), keys);
        assertThatThrownBy(() -> strict.deserialize(TOPIC, plain))
                .isInstanceOf(SerializationException.class)
                .hasMessageContaining("not payload-encrypted");

        DecryptingDeserializer<String> migrating = new DecryptingDeserializer<>(new StringDeserializer(), keys, true);
        assertThat(migrating.deserialize(TOPIC, plain)).isEqualTo("legacy");
    }

    @Test
    void unconfiguredWrapperFailsLoudly() {
        assertThatThrownBy(() -> new EncryptingSerializer<String>().serialize(TOPIC, "x"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> new DecryptingDeserializer<byte[]>(new ByteArrayDeserializer())
                .deserialize(TOPIC, new byte[] {1}))
                .isInstanceOf(IllegalStateException.class);
    }
}
