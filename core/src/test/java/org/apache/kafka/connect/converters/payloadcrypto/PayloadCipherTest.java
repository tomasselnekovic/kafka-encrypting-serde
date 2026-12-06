package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PayloadCipherTest {

    private static final byte[] PLAIN = "IBAN CH93 0076 2011 6238 5295 7".getBytes(StandardCharsets.UTF_8);

    private final MasterKey k1 = TestKeys.random("k1");
    private final StaticKeyProvider keys = StaticKeyProvider.of("k1", k1);

    @Test
    void roundTrip() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        assertThat(cipher.decrypt("t", cipher.encrypt("t", PLAIN))).isEqualTo(PLAIN);
    }

    @Test
    void emptyPayloadRoundTrip() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        byte[] enc = cipher.encrypt("t", new byte[0]);
        assertThat(cipher.decrypt("t", enc)).isEmpty();
    }

    @Test
    void headerLayoutMatchesSpec() {
        byte[] enc = new PayloadCipher(keys, false).encrypt("t", PLAIN);
        assertThat(enc[0]).isEqualTo((byte) 0xC3);
        assertThat(enc[1]).isEqualTo((byte) 0x28);
        assertThat(enc[2]).isEqualTo(PayloadCipher.VERSION_1);
        assertThat(enc[3]).isZero();
        assertThat(enc[4]).isEqualTo((byte) 2);
        assertThat(new String(enc, 5, 2, StandardCharsets.US_ASCII)).isEqualTo("k1");
        int overhead = 5 + 2 + PayloadCipher.SALT_LENGTH + PayloadCipher.NONCE_LENGTH + PayloadCipher.TAG_LENGTH;
        assertThat(enc).hasSize(PLAIN.length + overhead);
        assertThat(PayloadCipher.isEncrypted(enc)).isTrue();
    }

    @Test
    void ciphertextDoesNotContainPlaintextAndIsNonDeterministic() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        byte[] a = cipher.encrypt("t", PLAIN);
        byte[] b = cipher.encrypt("t", PLAIN);
        assertThat(indexOf(a, "CH93".getBytes(StandardCharsets.UTF_8))).isEqualTo(-1);
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void nonceIsACounterWithinASession() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        byte[] a = cipher.encrypt("t", PLAIN);
        byte[] b = cipher.encrypt("t", PLAIN);
        int nonceOffset = 5 + 2 + PayloadCipher.SALT_LENGTH;
        assertThat(ByteBuffer.wrap(a, nonceOffset + 4, 8).getLong()).isZero();
        assertThat(ByteBuffer.wrap(b, nonceOffset + 4, 8).getLong()).isEqualTo(1);
        // same session -> same salt
        assertThat(slice(a, 7, 16)).isEqualTo(slice(b, 7, 16));
    }

    @Test
    void separateCipherInstancesUseSeparateSessions() {
        byte[] a = new PayloadCipher(keys, false).encrypt("t", PLAIN);
        byte[] b = new PayloadCipher(keys, false).encrypt("t", PLAIN);
        assertThat(slice(a, 7, 16)).isNotEqualTo(slice(b, 7, 16));
        // and each decrypts with any other instance holding the master key
        assertThat(new PayloadCipher(keys, false).decrypt("t", a)).isEqualTo(PLAIN);
        assertThat(new PayloadCipher(keys, false).decrypt("t", b)).isEqualTo(PLAIN);
    }

    @Test
    void everyTamperedByteIsDetected() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        byte[] enc = cipher.encrypt("t", PLAIN);
        // Skip bytes 0-2 (magic/version: different error path) and the key id (unknown key path).
        for (int i = 3; i < enc.length; i++) {
            if (i >= 5 && i < 7) {
                continue;
            }
            byte[] tampered = enc.clone();
            tampered[i] ^= 0x01;
            int pos = i;
            assertThatThrownBy(() -> cipher.decrypt("t", tampered))
                    .as("tampered byte %d", pos)
                    .isInstanceOf(SerializationException.class);
        }
    }

    @Test
    void truncatedPayloadIsRejected() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        byte[] enc = cipher.encrypt("t", PLAIN);
        assertThatThrownBy(() -> cipher.decrypt("t", slice(enc, 0, 20)))
                .isInstanceOf(SerializationException.class);
    }

    @Test
    void sameIdButDifferentKeyMaterialFails() {
        byte[] enc = new PayloadCipher(keys, false).encrypt("t", PLAIN);
        PayloadCipher attacker = new PayloadCipher(TestKeys.single("k1"), false);
        assertThatThrownBy(() -> attacker.decrypt("t", enc))
                .isInstanceOf(SerializationException.class)
                .hasMessageContaining("authentication failed");
    }

    @Test
    void unknownKeyIdFails() {
        byte[] enc = new PayloadCipher(keys, false).encrypt("t", PLAIN);
        PayloadCipher other = new PayloadCipher(TestKeys.single("k2"), false);
        assertThatThrownBy(() -> other.decrypt("t", enc))
                .isInstanceOf(SerializationException.class)
                .hasMessageContaining("Unknown payload encryption key id 'k1'");
    }

    @Test
    void topicBindingRejectsCopiesToAnotherTopic() {
        PayloadCipher cipher = new PayloadCipher(keys, true);
        byte[] enc = cipher.encrypt("payments", PLAIN);
        assertThat(enc[3]).isEqualTo((byte) PayloadCipher.FLAG_TOPIC_BOUND);
        assertThat(cipher.decrypt("payments", enc)).isEqualTo(PLAIN);
        assertThatThrownBy(() -> cipher.decrypt("other.payments", enc))
                .isInstanceOf(SerializationException.class);
    }

    @Test
    void withoutTopicBindingRecordsSurviveTopicRenames() {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        byte[] enc = cipher.encrypt("payments", PLAIN);
        assertThat(cipher.decrypt("source.payments", enc)).isEqualTo(PLAIN); // e.g. MirrorMaker 2 copy
    }

    @Test
    void rotationKeepsOldRecordsReadable() {
        MasterKey k2 = TestKeys.random("k2");
        byte[] old = new PayloadCipher(StaticKeyProvider.of("k1", k1), false).encrypt("t", PLAIN);
        PayloadCipher rotated = new PayloadCipher(StaticKeyProvider.of("k2", k1, k2), false);
        byte[] fresh = rotated.encrypt("t", PLAIN);
        assertThat(new String(fresh, 5, 2, StandardCharsets.US_ASCII)).isEqualTo("k2");
        assertThat(rotated.decrypt("t", old)).isEqualTo(PLAIN);
        assertThat(rotated.decrypt("t", fresh)).isEqualTo(PLAIN);
    }

    @Test
    void concurrentEncryptionNeverReusesANonce() throws Exception {
        PayloadCipher cipher = new PayloadCipher(keys, false);
        int threads = 8;
        int perThread = 5_000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<List<byte[]>>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    List<byte[]> out = new ArrayList<>(perThread);
                    for (int i = 0; i < perThread; i++) {
                        out.add(cipher.encrypt("t", PLAIN));
                    }
                    return out;
                }));
            }
            Set<ByteBuffer> saltAndNonce = new HashSet<>();
            PayloadCipher reader = new PayloadCipher(keys, false);
            for (Future<List<byte[]>> f : futures) {
                for (byte[] enc : f.get()) {
                    saltAndNonce.add(ByteBuffer.wrap(slice(enc, 7, 16 + 12)));
                    assertThat(reader.decrypt("t", enc)).isEqualTo(PLAIN);
                }
            }
            assertThat(saltAndNonce).hasSize(threads * perThread);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void plaintextIsNotMistakenForCiphertext() {
        assertThat(PayloadCipher.isEncrypted("{\"a\":1}".getBytes(StandardCharsets.UTF_8))).isFalse();
        assertThat(PayloadCipher.isEncrypted(new byte[] {0, 0, 0, 0, 1, 2})).isFalse(); // Confluent wire format
        assertThat(PayloadCipher.isEncrypted(null)).isFalse();
    }

    // ------------------------------------------------------------ cleartext schema id

    @Test
    void cleartextSchemaIdKeepsTheConfluentPrefixAndEncryptsTheBody() {
        byte[] confluent = confluent(42, PLAIN);
        byte[] sealed = new PayloadCipher(keys, false, true).seal("t", confluent);

        assertThat(slice(sealed, 0, 5)).isEqualTo(slice(confluent, 0, 5));
        assertThat(PayloadCipher.hasCleartextSchemaId(sealed)).isTrue();
        assertThat(PayloadCipher.isEncrypted(sealed)).isFalse();
        assertThat(indexOf(sealed, "CH93".getBytes(StandardCharsets.UTF_8))).isEqualTo(-1);
        // the reader needs no flag: the layout is detected
        assertThat(new PayloadCipher(keys, false).open("t", sealed)).isEqualTo(confluent);
    }

    @Test
    void translatedSchemaIdStillDecryptsAndReachesTheInnerDeserializer() {
        byte[] sealed = new PayloadCipher(keys, false, true).seal("t", confluent(42, PLAIN));
        ByteBuffer.wrap(sealed).putInt(1, 4711); // e.g. id translation during replication

        byte[] opened = new PayloadCipher(keys, false).open("t", sealed);
        assertThat(ByteBuffer.wrap(opened).getInt(1)).isEqualTo(4711);
        assertThat(slice(opened, 5, PLAIN.length)).isEqualTo(PLAIN);
    }

    @Test
    void bodyIsStillAuthenticatedWithCleartextSchemaId() {
        PayloadCipher cipher = new PayloadCipher(keys, false, true);
        byte[] sealed = cipher.seal("t", confluent(42, PLAIN));
        for (int i = 5 + 3; i < sealed.length; i++) {
            if (i >= 5 + 5 && i < 5 + 7) {
                continue; // key id: unknown-key path
            }
            byte[] tampered = sealed.clone();
            tampered[i] ^= 0x01;
            assertThatThrownBy(() -> cipher.open("t", tampered)).isInstanceOf(SerializationException.class);
        }
    }

    @Test
    void cleartextSchemaIdOnlyAppliesToConfluentFormat() {
        byte[] sealed = new PayloadCipher(keys, false, true).seal("t", PLAIN); // does not start with 0x00
        assertThat(PayloadCipher.isEncrypted(sealed)).isTrue();
        assertThat(new PayloadCipher(keys, false).open("t", sealed)).isEqualTo(PLAIN);
    }

    static byte[] confluent(int schemaId, byte[] body) {
        return ByteBuffer.allocate(5 + body.length).put((byte) 0).putInt(schemaId).put(body).array();
    }

    static byte[] slice(byte[] a, int from, int len) {
        byte[] r = new byte[len];
        System.arraycopy(a, from, r, 0, len);
        return r;
    }

    static int indexOf(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }
}
