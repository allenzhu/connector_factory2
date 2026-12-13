package io.automq.connect.utils;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Version {
    private static final Logger LOG = LoggerFactory.getLogger(Version.class);
    private static final String UNKNOWN = "unknown";
    private static final ConcurrentMap<Class<?>, String> VERSIONS = new ConcurrentHashMap<>();

    private Version() {
    }

    public static String forClass(Class<?> type) {
        return VERSIONS.computeIfAbsent(type, Version::readVersion);
    }

    private static String readVersion(Class<?> type) {
        String implementationVersion = type.getPackage().getImplementationVersion();
        if (!Strings.isNullOrBlank(implementationVersion)) {
            return implementationVersion;
        }
        try (InputStream input = type.getResourceAsStream("version.properties")) {
            if (input != null) {
                Properties properties = new Properties();
                properties.load(input);
                return properties.getProperty("version", UNKNOWN).trim();
            }
            LOG.warn("No version resource found for {}", type.getName());
        } catch (IOException error) {
            LOG.warn("Failed to read the version resource for {}", type.getName(), error);
        }
        return UNKNOWN;
    }
}
