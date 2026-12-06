package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.config.ConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig.STATIC_ACTIVE_KEY_ID;
import static org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig.STATIC_KEYS;
import static org.apache.kafka.connect.converters.payloadcrypto.PayloadEncryptionConfig.STATIC_KEYS_FILE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StaticKeyProviderTest {

    @Test
    void singleInlineKeyIsActive() {
        StaticKeyProvider p = new StaticKeyProvider();
        p.configure(Map.of(STATIC_KEYS, "k1:" + TestKeys.randomBase64()));
        assertThat(p.activeKey().id()).isEqualTo("k1");
        assertThat(p.key("k1")).isSameAs(p.activeKey());
        assertThat(p.key("nope")).isNull();
    }

    @Test
    void severalKeysNeedAnActiveId() {
        String keys = "k1:" + TestKeys.randomBase64() + ", k2:" + TestKeys.randomBase64();
        StaticKeyProvider p = new StaticKeyProvider();
        assertThatThrownBy(() -> p.configure(Map.of(STATIC_KEYS, keys)))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining(STATIC_ACTIVE_KEY_ID);

        p.configure(Map.of(STATIC_KEYS, keys, STATIC_ACTIVE_KEY_ID, "k2"));
        assertThat(p.activeKey().id()).isEqualTo("k2");
        assertThat(p.key("k1")).isNotNull();
    }

    @Test
    void keysFileWithComments(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("payload.keys");
        Files.writeString(file, """
                # retired 2026-10
                k-2026-10:%s

                k-2026-11:%s
                """.formatted(TestKeys.randomBase64(), TestKeys.randomBase64()));
        StaticKeyProvider p = new StaticKeyProvider();
        p.configure(Map.of(STATIC_KEYS_FILE, file.toString(), STATIC_ACTIVE_KEY_ID, "k-2026-11"));
        assertThat(p.activeKey().id()).isEqualTo("k-2026-11");
        assertThat(p.key("k-2026-10")).isNotNull();
    }

    @Test
    void rejectsBadKeys() {
        StaticKeyProvider p = new StaticKeyProvider();
        assertThatThrownBy(() -> p.configure(Map.of()))
                .isInstanceOf(ConfigException.class);
        assertThatThrownBy(() -> p.configure(Map.of(STATIC_KEYS, "k1:not-base64!")))
                .isInstanceOf(ConfigException.class);
        assertThatThrownBy(() -> p.configure(Map.of(STATIC_KEYS, "k1:AAAA")))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("32 bytes");
        assertThatThrownBy(() -> p.configure(Map.of(STATIC_KEYS, "bad id:" + TestKeys.randomBase64())))
                .isInstanceOf(ConfigException.class);
        assertThatThrownBy(() -> p.configure(Map.of(STATIC_KEYS,
                "k1:" + TestKeys.randomBase64() + ",k1:" + TestKeys.randomBase64())))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("twice");
    }

    @Test
    void toStringNeverShowsKeyMaterial() {
        String b64 = TestKeys.randomBase64();
        assertThat(MasterKey.fromBase64("k1", b64).toString()).doesNotContain(b64).contains("***");
    }
}
