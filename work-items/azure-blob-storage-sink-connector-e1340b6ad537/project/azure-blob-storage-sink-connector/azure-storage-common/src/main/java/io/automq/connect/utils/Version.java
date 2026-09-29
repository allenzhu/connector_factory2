package io.automq.connect.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public final class Version {
    private static final Logger log = LoggerFactory.getLogger(Version.class);
    private static final String PATH = "version.properties";
    private static final String UNKNOWN_VERSION = "unknown";
    private static final ConcurrentMap<Class<?>, String> versionsByClass =
            new ConcurrentHashMap<>();

    private Version() {
    }

    public static String forClass(Class<?> type) {
        Objects.requireNonNull(type, "The class reference may not be null");
        return versionsByClass.computeIfAbsent(type, Version::readVersion);
    }

    private static String readVersion(Class<?> type) {
        try {
            String version = type.getPackage().getImplementationVersion();
            if (version != null && !version.trim().isEmpty()) {
                return version;
            }
            try (InputStream stream = type.getResourceAsStream(PATH)) {
                if (stream == null) {
                    log.warn(
                            "Version resource was not found for class={}, resource={}/{}",
                            type.getName(),
                            packagePath(type),
                            PATH);
                    return UNKNOWN_VERSION;
                }
                Properties properties = new Properties();
                properties.load(stream);
                return properties.getProperty("version", UNKNOWN_VERSION).trim();
            }
        } catch (Exception e) {
            log.warn(
                    "Failed to read connector version for class={}, resource={}/{}",
                    type.getName(),
                    packagePath(type),
                    PATH,
                    e);
            return UNKNOWN_VERSION;
        }
    }

    private static String packagePath(Class<?> type) {
        return type.getPackage().getName().replace('.', '/');
    }
}
