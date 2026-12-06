package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.errors.SerializationException;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * AES-256-GCM envelope for an already serialized Kafka payload.
 *
 * <h2>Wire format, version 1</h2>
 * <pre>
 * offset      size  field
 * 0           2     magic 0xC3 0x28 (an invalid UTF-8 sequence, so it never collides with
 *                   UTF-8 text or JSON, nor with the Confluent wire format, which starts 0x00)
 * 2           1     format version = 0x01
 * 3           1     flags, bit 0 = topic name is bound into the AAD
 * 4           1     key id length n (1..64)
 * 5           n     key id, US-ASCII
 * 5+n         16    session salt
 * 21+n        12    nonce = 4 zero bytes + 8-byte big-endian per-session counter
 * 33+n        ...   ciphertext followed by the 16-byte GCM tag
 * </pre>
 * The whole header (bytes 0 .. 33+n) is authenticated as AAD, plus the topic name if flag bit 0 is set.
 *
 * <h2>Cleartext schema id (optional)</h2>
 * With {@code cleartextSchemaId}, a payload in Confluent wire format keeps its 5-byte prefix in clear:
 * <pre>
 * 0x00 | 4-byte schema id | envelope v1 (as above) of the body after the prefix
 * </pre>
 * The prefix is not part of the AAD, so a schema id rewritten in transit (registry migration, id
 * translation during replication) still decrypts, and the inner deserializer sees the rewritten id.
 *
 * <h2>Why session keys</h2>
 * A static master key may live for years and encrypt billions of records across many producers.
 * Random 96-bit GCM nonces under a single key become risky after about 2^32 messages. Instead,
 * every cipher instance picks a random 128-bit salt and derives a session key
 * {@code HKDF-SHA256(masterKey, salt, info)}. Within a session the nonce is a counter, so nonces never
 * repeat; distinct sessions have distinct keys. A session rolls over after {@link #MAX_RECORDS_PER_SESSION}.
 *
 * <p>Thread-safe.
 */
public final class PayloadCipher {

    public static final byte MAGIC_0 = (byte) 0xC3;
    public static final byte MAGIC_1 = (byte) 0x28;
    public static final byte VERSION_1 = 0x01;

    static final int FLAG_TOPIC_BOUND = 0x01;
    static final int SALT_LENGTH = 16;
    static final int NONCE_LENGTH = 12;
    static final int TAG_LENGTH = 16;
    static final int FIXED_HEADER_LENGTH = 5;
    static final long MAX_RECORDS_PER_SESSION = 1L << 32;
    /** Confluent wire format: magic byte 0x00 + 4-byte schema id. */
    public static final int CONFLUENT_PREFIX_LENGTH = 5;

    private static final String TRANSFORMATION = "AES/GCM/NoPadding";
    private static final byte[] HKDF_INFO_PREFIX =
            "kafka-encrypting-serde/payload/v1/".getBytes(StandardCharsets.US_ASCII);
    private static final int DECRYPT_CACHE_SIZE = 1024;

    private final KeyProvider keyProvider;
    private final boolean bindTopic;
    private final boolean cleartextSchemaId;
    private final SecureRandom random = new SecureRandom();
    private final AtomicReference<Session> session = new AtomicReference<>();
    private final Map<SessionId, SecretKeySpec> decryptKeys = new LinkedHashMap<SessionId, SecretKeySpec>(64, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<SessionId, SecretKeySpec> eldest) {
            return size() > DECRYPT_CACHE_SIZE;
        }
    };

    public PayloadCipher(KeyProvider keyProvider, boolean bindTopic) {
        this(keyProvider, bindTopic, false);
    }

    public PayloadCipher(KeyProvider keyProvider, boolean bindTopic, boolean cleartextSchemaId) {
        this.keyProvider = Objects.requireNonNull(keyProvider, "keyProvider");
        this.bindTopic = bindTopic;
        this.cleartextSchemaId = cleartextSchemaId;
    }

    /** True if the bytes are a complete envelope: magic bytes and a known format version at offset 0. */
    public static boolean isEncrypted(byte[] data) {
        return isEnvelopeAt(data, 0);
    }

    /** True if the bytes are {@code 0x00 | schema id | envelope}: Confluent prefix kept in clear. */
    public static boolean hasCleartextSchemaId(byte[] data) {
        return data != null && data.length > CONFLUENT_PREFIX_LENGTH && data[0] == 0
                && isEnvelopeAt(data, CONFLUENT_PREFIX_LENGTH);
    }

    /** True for either layout produced by {@link #seal}. */
    public static boolean isSealed(byte[] data) {
        return isEncrypted(data) || hasCleartextSchemaId(data);
    }

    private static boolean isEnvelopeAt(byte[] data, int offset) {
        return data != null
                && data.length - offset >= FIXED_HEADER_LENGTH
                && data[offset] == MAGIC_0
                && data[offset + 1] == MAGIC_1
                && data[offset + 2] == VERSION_1;
    }

    /**
     * Encrypts a serialized payload. With {@code cleartextSchemaId} and a Confluent-format payload, the
     * 5-byte prefix stays in clear and only the body is encrypted; otherwise the whole payload is.
     */
    public byte[] seal(String topic, byte[] plaintext) {
        Objects.requireNonNull(plaintext, "plaintext");
        if (cleartextSchemaId && plaintext.length >= CONFLUENT_PREFIX_LENGTH && plaintext[0] == 0) {
            byte[] envelope = encrypt(topic,
                    Arrays.copyOfRange(plaintext, CONFLUENT_PREFIX_LENGTH, plaintext.length));
            byte[] out = new byte[CONFLUENT_PREFIX_LENGTH + envelope.length];
            System.arraycopy(plaintext, 0, out, 0, CONFLUENT_PREFIX_LENGTH);
            System.arraycopy(envelope, 0, out, CONFLUENT_PREFIX_LENGTH, envelope.length);
            return out;
        }
        return encrypt(topic, plaintext);
    }

    /** Reverses {@link #seal} for either layout; the prefix (possibly rewritten in transit) is kept as found. */
    public byte[] open(String topic, byte[] data) {
        if (isEncrypted(data)) {
            return decrypt(topic, data);
        }
        if (hasCleartextSchemaId(data)) {
            byte[] body = decrypt(topic, Arrays.copyOfRange(data, CONFLUENT_PREFIX_LENGTH, data.length));
            byte[] out = new byte[CONFLUENT_PREFIX_LENGTH + body.length];
            System.arraycopy(data, 0, out, 0, CONFLUENT_PREFIX_LENGTH);
            System.arraycopy(body, 0, out, CONFLUENT_PREFIX_LENGTH, body.length);
            return out;
        }
        throw new SerializationException("Payload is not in payload-encryption format v1 (magic bytes missing)");
    }

    public byte[] encrypt(String topic, byte[] plaintext) {
        Objects.requireNonNull(plaintext, "plaintext");
        if (bindTopic && topic == null) {
            throw new SerializationException("Topic binding is enabled but no topic was given");
        }
        Session s;
        long counter;
        do {
            s = currentSession();
            counter = s.counter.getAndIncrement();
        } while (counter >= MAX_RECORDS_PER_SESSION && rollOver(s));

        byte[] keyId = s.keyIdBytes;
        int headerLength = FIXED_HEADER_LENGTH + keyId.length + SALT_LENGTH + NONCE_LENGTH;
        byte[] out = new byte[headerLength + plaintext.length + TAG_LENGTH];
        ByteBuffer.wrap(out)
                .put(MAGIC_0).put(MAGIC_1).put(VERSION_1)
                .put((byte) (bindTopic ? FLAG_TOPIC_BOUND : 0))
                .put((byte) keyId.length).put(keyId)
                .put(s.salt)
                .putInt(0).putLong(counter);

        try {
            Cipher cipher = Cipher.getInstance(TRANSFORMATION);
            cipher.init(Cipher.ENCRYPT_MODE, s.key,
                    new GCMParameterSpec(TAG_LENGTH * 8, out, headerLength - NONCE_LENGTH, NONCE_LENGTH));
            cipher.updateAAD(out, 0, headerLength);
            if (bindTopic) {
                cipher.updateAAD(topic.getBytes(StandardCharsets.UTF_8));
            }
            int written = cipher.doFinal(plaintext, 0, plaintext.length, out, headerLength);
            if (written != plaintext.length + TAG_LENGTH) {
                throw new SerializationException("Unexpected ciphertext length " + written);
            }
            return out;
        } catch (GeneralSecurityException e) {
            throw new SerializationException("Payload encryption failed", e);
        }
    }

    public byte[] decrypt(String topic, byte[] data) {
        if (!isEncrypted(data)) {
            throw new SerializationException("Payload is not in payload-encryption format v1 (magic bytes missing)");
        }
        int flags = data[3] & 0xFF;
        int keyIdLength = data[4] & 0xFF;
        if (keyIdLength < 1 || keyIdLength > 64) {
            throw new SerializationException("Corrupt encrypted payload: key id length " + keyIdLength);
        }
        int headerLength = FIXED_HEADER_LENGTH + keyIdLength + SALT_LENGTH + NONCE_LENGTH;
        if (data.length < headerLength + TAG_LENGTH) {
            throw new SerializationException("Corrupt encrypted payload: too short (" + data.length + " bytes)");
        }
        String keyId = new String(data, FIXED_HEADER_LENGTH, keyIdLength, StandardCharsets.US_ASCII);
        boolean topicBound = (flags & FLAG_TOPIC_BOUND) != 0;
        if (topicBound && topic == null) {
            throw new SerializationException("Record is bound to its topic but no topic was given");
        }

        MasterKey masterKey = keyProvider.key(keyId);
        if (masterKey == null) {
            throw new SerializationException("Unknown payload encryption key id '" + keyId
                    + "': the consumer does not hold the key this record was encrypted with");
        }
        byte[] salt = Arrays.copyOfRange(data, FIXED_HEADER_LENGTH + keyIdLength,
                FIXED_HEADER_LENGTH + keyIdLength + SALT_LENGTH);
        SecretKeySpec sessionKey = decryptionKey(masterKey, salt);

        try {
            Cipher cipher = Cipher.getInstance(TRANSFORMATION);
            cipher.init(Cipher.DECRYPT_MODE, sessionKey,
                    new GCMParameterSpec(TAG_LENGTH * 8, data, headerLength - NONCE_LENGTH, NONCE_LENGTH));
            cipher.updateAAD(data, 0, headerLength);
            if (topicBound) {
                cipher.updateAAD(topic.getBytes(StandardCharsets.UTF_8));
            }
            return cipher.doFinal(data, headerLength, data.length - headerLength);
        } catch (AEADBadTagException e) {
            throw new SerializationException("Payload authentication failed for key id '" + keyId
                    + "': wrong key material, tampered record" + (topicBound ? ", or record copied from another topic" : ""), e);
        } catch (GeneralSecurityException e) {
            throw new SerializationException("Payload decryption failed", e);
        }
    }

    private Session currentSession() {
        MasterKey active = keyProvider.activeKey();
        Session s = session.get();
        if (s != null && s.masterKey == active) {
            return s;
        }
        Session fresh = newSession(active);
        // If another thread won the race, use its session; otherwise ours.
        return session.compareAndSet(s, fresh) ? fresh : session.get();
    }

    /** Replace an exhausted session. Always returns true so the encrypt loop retries. */
    private boolean rollOver(Session exhausted) {
        session.compareAndSet(exhausted, newSession(exhausted.masterKey));
        return true;
    }

    private Session newSession(MasterKey masterKey) {
        byte[] salt = new byte[SALT_LENGTH];
        random.nextBytes(salt);
        return new Session(masterKey, salt, deriveSessionKey(masterKey, salt));
    }

    private SecretKeySpec decryptionKey(MasterKey masterKey, byte[] salt) {
        SessionId id = new SessionId(masterKey, ByteBuffer.wrap(salt));
        synchronized (decryptKeys) {
            SecretKeySpec cached = decryptKeys.get(id);
            if (cached != null) {
                return cached;
            }
        }
        SecretKeySpec derived = deriveSessionKey(masterKey, salt);
        synchronized (decryptKeys) {
            decryptKeys.put(id, derived);
        }
        return derived;
    }

    private static SecretKeySpec deriveSessionKey(MasterKey masterKey, byte[] salt) {
        byte[] keyId = masterKey.id().getBytes(StandardCharsets.US_ASCII);
        byte[] info = new byte[HKDF_INFO_PREFIX.length + keyId.length];
        System.arraycopy(HKDF_INFO_PREFIX, 0, info, 0, HKDF_INFO_PREFIX.length);
        System.arraycopy(keyId, 0, info, HKDF_INFO_PREFIX.length, keyId.length);
        byte[] okm = Hkdf.deriveSha256(masterKey.materialUnsafe(), salt, info, 32);
        try {
            return new SecretKeySpec(okm, "AES");
        } finally {
            Arrays.fill(okm, (byte) 0);
        }
    }

    private static final class Session {
        final MasterKey masterKey;
        final byte[] keyIdBytes;
        final byte[] salt;
        final SecretKeySpec key;
        final AtomicLong counter = new AtomicLong();

        Session(MasterKey masterKey, byte[] salt, SecretKeySpec key) {
            this.masterKey = masterKey;
            this.keyIdBytes = masterKey.id().getBytes(StandardCharsets.US_ASCII);
            this.salt = salt;
            this.key = key;
        }
    }

    /** Identity of the master key object (not just the id), so reloaded material never hits a stale cache entry. */
    private static final class SessionId {
        private final MasterKey masterKey;
        private final ByteBuffer salt;

        SessionId(MasterKey masterKey, ByteBuffer salt) {
            this.masterKey = masterKey;
            this.salt = salt;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof SessionId)) {
                return false;
            }
            SessionId other = (SessionId) o;
            return other.masterKey == masterKey && other.salt.equals(salt);
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(masterKey) * 31 + salt.hashCode();
        }
    }
}
