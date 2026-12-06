package org.apache.kafka.connect.converters.payloadcrypto.tools;

import org.apache.kafka.connect.converters.payloadcrypto.MasterKey;

import java.security.SecureRandom;
import java.util.Base64;

/**
 * Prints a new random AES-256 key as {@code id:BASE64}, the format expected by
 * {@code payload.encryption.static.keys} and {@code payload.encryption.static.keys.file}.
 *
 * <pre>java -cp kafka-encrypting-serde.jar org.apache.kafka.connect.converters.payloadcrypto.tools.GenerateKey my-key-2026-11</pre>
 */
public final class GenerateKey {

    private GenerateKey() {
    }

    public static void main(String[] args) {
        String id = args.length > 0 ? args[0] : "key-1";
        byte[] key = new byte[MasterKey.KEY_LENGTH_BYTES];
        new SecureRandom().nextBytes(key);
        new MasterKey(id, key); // validates the id
        System.out.println(id + ":" + Base64.getEncoder().encodeToString(key));
    }
}
