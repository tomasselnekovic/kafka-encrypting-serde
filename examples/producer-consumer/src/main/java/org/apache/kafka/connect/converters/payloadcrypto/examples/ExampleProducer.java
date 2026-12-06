package org.apache.kafka.connect.converters.payloadcrypto.examples;

import org.apache.kafka.connect.converters.payloadcrypto.EncryptingSerializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * Produces Avro {@link Payment} records through Schema Registry, with the payload encrypted by the
 * client's static key. The record key stays in clear (partitioning and compaction keep working).
 *
 * <p>The only difference from a normal Avro producer is two lines of configuration: the value
 * serializer becomes {@link EncryptingSerializer} and the real serializer moves to
 * {@code payload.encryption.inner.serializer}.
 *
 * <p>Usage: {@code ExampleProducer [count]}
 */
public final class ExampleProducer {

    private ExampleProducer() {
    }

    public static void main(String[] args) throws Exception {
        int count = args.length > 0 ? Integer.parseInt(args[0]) : 10;
        String topic = ExampleSettings.topic();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, ExampleSettings.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put("schema.registry.url", ExampleSettings.schemaRegistryUrl());

        // --- the two lines that turn on payload encryption -------------------------------
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, EncryptingSerializer.class.getName());
        props.put(PayloadEncryptionConfig.INNER_SERIALIZER, KafkaAvroSerializer.class.getName());
        // ----------------------------------------------------------------------------------
        ExampleSettings.addKeySettings(props);

        try (KafkaProducer<String, Payment> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                Payment payment = Payment.newBuilder()
                        .setId("pay-" + i)
                        .setIban("CH93 0076 2011 6238 5295 " + i)
                        .setHolder("Max Muster " + i)
                        .setAmountCents(1_000L * i)
                        .setCurrency("CHF")
                        .build();
                RecordMetadata md = producer.send(new ProducerRecord<>(topic, payment.getId(), payment)).get();
                System.out.printf("sent %s -> %s-%d@%d%n", payment.getId(), md.topic(), md.partition(), md.offset());
            }
        }
    }
}
