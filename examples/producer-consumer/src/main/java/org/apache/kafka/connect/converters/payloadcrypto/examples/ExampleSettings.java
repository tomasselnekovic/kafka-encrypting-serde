package org.apache.kafka.connect.converters.payloadcrypto.examples;

import org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Environment-driven settings shared by the examples.
 *
 * <pre>
 * BOOTSTRAP_SERVERS      default localhost:9092
 * SCHEMA_REGISTRY_URL    default http://localhost:8081
 * TOPIC                  default payments.encrypted
 * PAYLOAD_KEYS           inline keys "id:BASE64[,id:BASE64]"            (takes precedence)
 * PAYLOAD_KEYS_FILE      key file, one "id:BASE64" per line             default keys/demo.keys
 * PAYLOAD_ACTIVE_KEY_ID  needed when more than one key is configured
 * </pre>
 */
final class ExampleSettings {

    static final String DEMO_KEYS_FILE = "keys/demo.keys";

    private ExampleSettings() {
    }

    static String env(String name, String defaultValue) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? defaultValue : v;
    }

    static String bootstrapServers() {
        return env("BOOTSTRAP_SERVERS", "localhost:9092");
    }

    static String schemaRegistryUrl() {
        return env("SCHEMA_REGISTRY_URL", "http://localhost:8081");
    }

    static String topic() {
        return env("TOPIC", "payments.encrypted");
    }

    /** Adds the static key settings to the client properties. */
    static void addKeySettings(Properties props) {
        String inline = System.getenv("PAYLOAD_KEYS");
        if (inline != null && !inline.isBlank()) {
            props.put(PayloadEncryptionConfig.STATIC_KEYS, inline);
        } else {
            String file = env("PAYLOAD_KEYS_FILE", DEMO_KEYS_FILE);
            if (!Files.exists(Path.of(file))) {
                throw new IllegalStateException("Key file " + Path.of(file).toAbsolutePath() + " not found. "
                        + "Generate a key with org.apache.kafka.connect.converters.payloadcrypto.tools.GenerateKey");
            }
            if (file.equals(DEMO_KEYS_FILE)) {
                System.err.println("WARNING: using the demo key from " + DEMO_KEYS_FILE
                        + ". It is public; never use it for real data.");
            }
            props.put(PayloadEncryptionConfig.STATIC_KEYS_FILE, file);
        }
        String active = System.getenv("PAYLOAD_ACTIVE_KEY_ID");
        if (active != null && !active.isBlank()) {
            props.put(PayloadEncryptionConfig.STATIC_ACTIVE_KEY_ID, active);
        }
    }
}
