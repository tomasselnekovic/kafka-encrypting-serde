package org.apache.kafka.connect.converters.payloadcrypto;

import java.security.SecureRandom;
import java.util.Base64;

final class TestKeys {

    private static final SecureRandom RANDOM = new SecureRandom();

    private TestKeys() {
    }

    static String randomBase64() {
        byte[] k = new byte[32];
        RANDOM.nextBytes(k);
        return Base64.getEncoder().encodeToString(k);
    }

    static MasterKey random(String id) {
        return MasterKey.fromBase64(id, randomBase64());
    }

    static StaticKeyProvider single(String id) {
        return StaticKeyProvider.of(id, random(id));
    }
}
