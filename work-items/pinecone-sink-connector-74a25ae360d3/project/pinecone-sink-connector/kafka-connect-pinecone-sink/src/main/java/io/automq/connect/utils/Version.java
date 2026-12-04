package io.automq.connect.utils;

import java.io.InputStream;
import java.util.Objects;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Version {
    private static final Logger LOG = LoggerFactory.getLogger(Version.class);
    private static final String RESOURCE = "version.properties";
    private static final String UNKNOWN_VERSION = "unknown";

    private static final ClassValue<String> VERSIONS =
            new ClassValue<>() {
                @Override
                protected String computeValue(Class<?> type) {
                    return readVersion(type);
                }
            };

    private Version() {}

    public static String forClass(Class<?> type) {
        return VERSIONS.get(Objects.requireNonNull(type, "The class reference may not be null"));
    }

    private static String readVersion(Class<?> type) {
        try {
            Package packageInfo = type.getPackage();
            String implementationVersion =
                    packageInfo == null ? null : packageInfo.getImplementationVersion();
            if (!Strings.isNullOrBlank(implementationVersion)) {
                return implementationVersion;
            }
            try (InputStream resource = type.getResourceAsStream(RESOURCE)) {
                if (resource != null) {
                    Properties properties = new Properties();
                    properties.load(resource);
                    return properties.getProperty("version", UNKNOWN_VERSION).trim();
                }
            }
            LOG.warn("Could not find {} for {}", RESOURCE, type.getName());
        } catch (Exception e) {
            LOG.warn("Could not read {} for {}", RESOURCE, type.getName(), e);
        }
        return UNKNOWN_VERSION;
    }
}
