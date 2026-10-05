package io.automq.connect.gcs.util;

import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Version {
    private static final Logger log = LoggerFactory.getLogger(Version.class);
    private static final String VERSION;

    public static String getVersion() {
        return VERSION;
    }

    static {
        String versionProperty = "unknown";
        try {
            Properties props = new Properties();
            props.load(Version.class.getResourceAsStream("/kafka-connect-gcs-version.properties"));
            versionProperty = props.getProperty("version", versionProperty).trim();
        }
        catch (Exception e) {
            log.warn("Error while loading version:", (Throwable)e);
            versionProperty = "unknown";
        }
        VERSION = versionProperty;
    }
}

