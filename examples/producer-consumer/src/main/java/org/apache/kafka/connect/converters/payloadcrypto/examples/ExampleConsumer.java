package org.apache.kafka.connect.converters.payloadcrypto.examples;

import org.apache.kafka.connect.converters.payloadcrypto.DecryptingDeserializer;
import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;
import org.apache.kafka.connect.converters.payloadcrypto.examples.avro.Payment;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Consumes and decrypts the records written by {@link ExampleProducer}. Stops after
 * {@code idleSeconds} without new records (default 10).
 *
 * <p>Usage: {@code ExampleConsumer [idleSeconds]}
 */
public final class ExampleConsumer {

    private ExampleConsumer() {
    }

    public static void main(String[] args) {
        int idleSeconds = args.length > 0 ? Integer.parseInt(args[0]) : 10;
        String topic = ExampleSettings.topic();

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, ExampleSettings.bootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, ExampleSettings.env("GROUP_ID", "payload-encryption-example"));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put("schema.registry.url", ExampleSettings.schemaRegistryUrl());
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, true);

        // --- the two lines that turn on payload decryption --------------------------------
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, DecryptingDeserializer.class.getName());
        props.put(PayloadEncryptionConfig.INNER_DESERIALIZER, KafkaAvroDeserializer.class.getName());
        // ----------------------------------------------------------------------------------
        ExampleSettings.addKeySettings(props);

        try (KafkaConsumer<String, Payment> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long lastRecord = System.currentTimeMillis();
            while (System.currentTimeMillis() - lastRecord < idleSeconds * 1000L) {
                try {
                    for (ConsumerRecord<String, Payment> r : consumer.poll(Duration.ofMillis(500))) {
                        Payment p = r.value();
                        System.out.printf("%s-%d@%d key=%s holder=%s iban=%s amount=%d %s%n",
                                r.topic(), r.partition(), r.offset(), r.key(),
                                p.getHolder(), p.getIban(), p.getAmountCents(), p.getCurrency());
                        lastRecord = System.currentTimeMillis();
                    }
                } catch (RecordDeserializationException e) {
                    // Wrong key, unknown key id or tampered record. Here: report and skip it.
                    System.err.printf("cannot decrypt %s@%d: %s%n", e.topicPartition(), e.offset(),
                            e.getCause() != null ? e.getCause().getMessage() : e.getMessage());
                    consumer.seek(e.topicPartition(), e.offset() + 1);
                }
            }
        }
    }
}
