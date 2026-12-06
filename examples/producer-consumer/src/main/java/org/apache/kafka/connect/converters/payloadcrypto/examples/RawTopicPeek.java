package org.apache.kafka.connect.converters.payloadcrypto.examples;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.UUID;

/**
 * Shows what the Kafka platform (or anyone without the key) sees: the raw record values as hex.
 * Reads up to 5 records from the beginning of the topic.
 */
public final class RawTopicPeek {

    private RawTopicPeek() {
    }

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ExampleSettings.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "raw-peek-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());

        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(ExampleSettings.topic()));
            int shown = 0;
            long deadline = System.currentTimeMillis() + 15_000;
            while (shown < 5 && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, byte[]> r : consumer.poll(Duration.ofMillis(500))) {
                    byte[] v = r.value();
                    String hex = HexFormat.of().formatHex(v, 0, Math.min(v.length, 64));
                    System.out.printf("offset %d key=%s %d bytes: %s%s%n", r.offset(), r.key(), v.length, hex,
                            v.length > 64 ? "..." : "");
                    if (++shown == 5) {
                        break;
                    }
                }
            }
        }
    }
}
