package io.automq.connect.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

public final class Version {
    private static final Logger LOG = LoggerFactory.getLogger(Version.class);
    private static final ClassValue<String> VERSIONS =
        new ClassValue<>() {
            @Override
            protected String computeValue(Class<?> type) {
                String manifest = type.getPackage().getImplementationVersion();
                if (manifest != null && !manifest.isBlank()) {
                    return manifest;
                    }
                try (InputStream stream = type.getResourceAsStream("version.properties")) {
                    if (stream != null) {
                        Properties values = new Properties();
                        values.load(stream);
                        return values.getProperty("version", "unknown").trim();
                        }
                    } catch (IOException e) {
                    LOG.warn("Failed to read version for {}", type.getName(), e);
                    }
                return "unknown";
                }
            };

    private Version() {
    }

    public static String forClass(Class<?> type) {
        return VERSIONS.get(type);
    }
}
