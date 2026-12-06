package org.apache.kafka.connect.converters.payloadcrypto;

import org.apache.kafka.common.config.ConfigException;

import java.lang.reflect.InvocationTargetException;
import java.util.Map;

/**
 * Helpers for reading the untyped Kafka configuration map. Public so that adapters in other
 * packages (e.g. the Kafka Connect converter) configure themselves exactly like the serdes do.
 * Not a stable API.
 */
public final class ConfigUtil {

    private ConfigUtil() {
    }

    public static String getString(Map<String, ?> configs, String name) {
        Object v = configs.get(name);
        if (v == null) {
            return null;
        }
        if (v instanceof Class) {
            return ((Class<?>) v).getName();
        }
        return v.toString();
    }

    public static boolean getBoolean(Map<String, ?> configs, String name, boolean defaultValue) {
        Object v = configs.get(name);
        if (v == null) {
            return defaultValue;
        }
        if (v instanceof Boolean) {
            return (Boolean) v;
        }
        String s = v.toString().trim();
        if (s.equalsIgnoreCase("true")) {
            return true;
        }
        if (s.equalsIgnoreCase("false")) {
            return false;
        }
        throw new ConfigException(name, v, "expected true or false");
    }

    /**
     * Instantiates a class given as {@code Class} or class name, like Kafka does for serializer configs.
     * The class is resolved from the application's class path (thread context class loader first), so
     * the inner serde comes from the user project, in whatever version the user project uses.
     */
    public static <T> T newInstance(Map<String, ?> configs, String name, Class<T> type, String defaultClassName) {
        Object v = configs.get(name);
        if (v == null) {
            v = defaultClassName;
        }
        if (v == null) {
            throw new ConfigException("Missing required configuration '" + name + "'");
        }
        Class<?> clazz = v instanceof Class ? (Class<?>) v : loadClass(name, v.toString().trim());
        if (!type.isAssignableFrom(clazz)) {
            throw new ConfigException(name, clazz.getName(), "is not a " + type.getName());
        }
        try {
            return type.cast(clazz.getDeclaredConstructor().newInstance());
        } catch (InvocationTargetException e) {
            throw new ConfigException(name, clazz.getName(),
                    "constructor failed: " + e.getTargetException());
        } catch (ReflectiveOperationException e) {
            throw new ConfigException(name, clazz.getName(), "needs a public no-arg constructor: " + e);
        }
    }

    private static Class<?> loadClass(String name, String className) {
        ClassLoader tccl = Thread.currentThread().getContextClassLoader();
        try {
            if (tccl != null) {
                return Class.forName(className, true, tccl);
            }
        } catch (ClassNotFoundException ignored) {
            // fall through to this library's loader
        }
        try {
            return Class.forName(className, true, ConfigUtil.class.getClassLoader());
        } catch (ClassNotFoundException e) {
            throw new ConfigException(name, className, "class not found on the application class path");
        }
    }

    public static KeyProvider keyProviderFromConfig(Map<String, ?> configs) {
        KeyProvider provider = newInstance(configs, PayloadEncryptionConfig.KEY_PROVIDER_CLASS, KeyProvider.class,
                StaticKeyProvider.class.getName());
        provider.configure(configs);
        return provider;
    }
}
