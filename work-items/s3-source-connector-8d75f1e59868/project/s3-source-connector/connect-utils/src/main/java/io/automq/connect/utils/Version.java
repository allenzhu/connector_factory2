package io.automq.connect.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public final class Version {
    private static final Logger LOGGER = LoggerFactory.getLogger(Version.class);
    private static final String UNKNOWN_VERSION = "unknown";

    private Version() {
    }

    public static String forClass(Class<?> type) {
        String implementationVersion = type.getPackage().getImplementationVersion();
        if (implementationVersion != null && !implementationVersion.isBlank()) {
            return implementationVersion;
        }
        try (InputStream stream = type.getResourceAsStream("version.properties")) {
            if (stream == null) {
                return UNKNOWN_VERSION;
            }
            Properties properties = new Properties();
            properties.load(stream);
            return properties.getProperty("version", UNKNOWN_VERSION).trim();
        } catch (IOException e) {
            LOGGER.warn("Failed to read connector version, class={}", type.getName(), e);
            return UNKNOWN_VERSION;
        }
    }
}
