package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.config.ConfigException;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Key provider for static, client-held keys.
 *
 * <p>Keys come from {@link PayloadEncryptionConfig#STATIC_KEYS} ({@code id:BASE64,...}) and/or
 * {@link PayloadEncryptionConfig#STATIC_KEYS_FILE} (one {@code id:BASE64} per line). Several keys
 * can be configured at once for rotation: new records use the active key, old records still decrypt
 * with the retired ones.
 */
public class StaticKeyProvider implements KeyProvider {

    private volatile Map<String, MasterKey> keys = Collections.emptyMap();
    private volatile MasterKey active;

    /** Used when configured through {@link PayloadEncryptionConfig#KEY_PROVIDER_CLASS}. */
    public StaticKeyProvider() {
    }

    /** Programmatic construction, e.g. for Kafka Streams serdes. */
    public static StaticKeyProvider of(String activeKeyId, MasterKey... masterKeys) {
        StaticKeyProvider provider = new StaticKeyProvider();
        Map<String, MasterKey> map = new LinkedHashMap<>();
        for (MasterKey k : masterKeys) {
            addKey(map, k);
        }
        provider.init(map, activeKeyId);
        return provider;
    }

    /** Convenience for the common single-key case. */
    public static StaticKeyProvider single(String keyId, String base64Key) {
        return of(keyId, MasterKey.fromBase64(keyId, base64Key));
    }

    @Override
    public void configure(Map<String, ?> configs) {
        Map<String, MasterKey> map = new LinkedHashMap<>();

        String inline = ConfigUtil.getString(configs, PayloadEncryptionConfig.STATIC_KEYS);
        if (inline != null && !inline.trim().isEmpty()) {
            for (String entry : inline.split(",")) {
                if (!entry.trim().isEmpty()) {
                    addKey(map, parseEntry(entry, PayloadEncryptionConfig.STATIC_KEYS));
                }
            }
        }

        String file = ConfigUtil.getString(configs, PayloadEncryptionConfig.STATIC_KEYS_FILE);
        if (file != null && !file.trim().isEmpty()) {
            for (String line : readLines(Paths.get(file.trim()))) {
                String l = line.trim();
                if (!l.isEmpty() && !l.startsWith("#")) {
                    addKey(map, parseEntry(l, PayloadEncryptionConfig.STATIC_KEYS_FILE));
                }
            }
        }

        init(map, ConfigUtil.getString(configs, PayloadEncryptionConfig.STATIC_ACTIVE_KEY_ID));
    }

    private void init(Map<String, MasterKey> map, String activeKeyId) {
        if (map.isEmpty()) {
            throw new ConfigException("No payload encryption key configured: set "
                    + PayloadEncryptionConfig.STATIC_KEYS + " or " + PayloadEncryptionConfig.STATIC_KEYS_FILE);
        }
        MasterKey activeKey;
        if (activeKeyId == null || activeKeyId.trim().isEmpty()) {
            if (map.size() != 1) {
                throw new ConfigException(map.size() + " keys configured but "
                        + PayloadEncryptionConfig.STATIC_ACTIVE_KEY_ID + " is not set");
            }
            activeKey = map.values().iterator().next();
        } else {
            activeKey = map.get(activeKeyId.trim());
            if (activeKey == null) {
                throw new ConfigException("Active key id '" + activeKeyId + "' is not among the configured keys "
                        + map.keySet());
            }
        }
        this.keys = Collections.unmodifiableMap(map);
        this.active = activeKey;
    }

    private static MasterKey parseEntry(String entry, String source) {
        String e = entry.trim();
        int sep = e.indexOf(':');
        if (sep <= 0 || sep == e.length() - 1) {
            throw new ConfigException("Invalid key entry in " + source + ": expected 'id:BASE64'");
        }
        try {
            return MasterKey.fromBase64(e.substring(0, sep).trim(), e.substring(sep + 1));
        } catch (IllegalArgumentException ex) {
            throw new ConfigException("Invalid key entry in " + source + ": " + ex.getMessage());
        }
    }

    private static void addKey(Map<String, MasterKey> map, MasterKey key) {
        MasterKey existing = map.putIfAbsent(key.id(), key);
        if (existing != null && !existing.sameMaterial(key)) {
            throw new ConfigException("Key id '" + key.id() + "' is configured twice with different material");
        }
    }

    private static List<String> readLines(Path path) {
        try {
            return Files.readAllLines(path, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new ConfigException("Cannot read " + PayloadEncryptionConfig.STATIC_KEYS_FILE + " " + path
                    + ": " + e.getMessage());
        }
    }

    @Override
    public MasterKey activeKey() {
        MasterKey a = active;
        if (a == null) {
            throw new IllegalStateException("StaticKeyProvider is not configured");
        }
        return a;
    }

    @Override
    public MasterKey key(String keyId) {
        return keys.get(keyId);
    }
}
